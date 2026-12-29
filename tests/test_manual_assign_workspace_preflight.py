"""Manual assignment must preserve the dispatcher's workspace preflight."""

from tests import _b09_control_seams as control_seams

import logging
from unittest.mock import ANY, AsyncMock, MagicMock, patch
from types import SimpleNamespace

import pytest

import orchestrator.main as main
from orchestrator.application import access as access_composition
from orchestrator.application import controls as controls_composition
from orchestrator.services import job_assignment as job_assignment_module
from orchestrator.services import job_dispatcher as job_dispatcher_module
from orchestrator.services import (
    job_workspace_authority as job_workspace_authority_module,
)
import fastapi as fastapi_module
import httpx


JOB_ID = "00000000-0000-0000-0000-000000000101"
AGENT_ID = "00000000-0000-0000-0000-000000000201"


def _job(status: str, *, workspace_status: str | None = None) -> dict:
    context = {
        "_workspace_contract": {
            "version": 1,
            "requested_backend": "sandbox",
            "assigned_backend": "sandbox",
            "assignment_source": "test",
        }
    }
    if workspace_status:
        context["workspace_container"] = {
            "status": workspace_status,
            **(
                {"host": "workspace-test.svc", "port": 30022}
                if workspace_status == "ready"
                else {}
            ),
        }
        if workspace_status == "ready":
            context["workspace_container"]["_runtime_incarnation"] = (
                "11111111-1111-4111-8111-111111111111"
            )
    return {
        "id": JOB_ID,
        "status": status,
        "execution_lane": "pinned",
        "config_override": {"workspace": {"backend": "sandbox"}},
        "context": context,
    }


def _agent() -> dict:
    return {
        "id": AGENT_ID,
        "status": "ready",
        "pod_ip": "10.42.0.9",
        "pod_port": 8080,
    }


@pytest.fixture
def collaborators(monkeypatch):
    monkeypatch.setattr(access_composition, "require_admin", AsyncMock())
    monkeypatch.setattr(main.app.state.resources.postgres_db, "get_job", AsyncMock())
    monkeypatch.setattr(main.app.state.resources.postgres_db, "get_agent", AsyncMock())
    monkeypatch.setattr(
        main.app.state.resources.postgres_db, "shed_workspace_context", AsyncMock()
    )
    monkeypatch.setattr(
        main.app.state.resources.postgres_db,
        "prepare_pinned_job_for_workspace_resume",
        AsyncMock(return_value=True),
    )
    monkeypatch.setattr(
        main.app.state.resources.postgres_db,
        "claim_job_for_agent",
        AsyncMock(return_value=True),
    )
    monkeypatch.setattr(
        main.app.state.resources.postgres_db,
        "queue_job_for_resume",
        AsyncMock(return_value=True),
    )
    monkeypatch.setattr(job_dispatcher_module, "trigger_dispatch", MagicMock())
    # No workspace of an earlier run is being cleaned up; that refusal is
    # tests/test_job_resume_during_teardown_real_postgres.py's.
    monkeypatch.setattr(
        job_assignment_module, "refuse_during_workspace_cleanup", AsyncMock()
    )
    delivery = SimpleNamespace(
        dispatch=AsyncMock(return_value=True),
        resume=AsyncMock(return_value=True),
    )
    monkeypatch.setattr(
        controls_composition, "job_delivery_operations", lambda _resources: delivery
    )
    return delivery


@pytest.mark.asyncio
async def test_flag_on_manual_assign_guard_blocks_before_workspace_or_agent_io(
    collaborators, monkeypatch
):
    job = _job("paused", workspace_status="failed")
    main.app.state.resources.postgres_db.get_job.return_value = job
    monkeypatch.setattr(
        main.app.state.resources.settings, "completion_commands_enabled", True
    )
    blocked = fastapi_module.HTTPException(
        status_code=409, detail="completion finalizing"
    )
    guard = AsyncMock(side_effect=blocked)
    monkeypatch.setattr(
        main.app.state.resources.completion_control_boundary, "guard", guard
    )

    with pytest.raises(fastapi_module.HTTPException) as exc:
        await control_seams.assign_job_to_agent(MagicMock(), JOB_ID, AGENT_ID)

    assert exc.value.status_code == 409
    guard.assert_awaited_once_with(JOB_ID, source="manual_assign")
    main.app.state.resources.postgres_db.shed_workspace_context.assert_not_awaited()
    main.app.state.resources.postgres_db.prepare_pinned_job_for_workspace_resume.assert_not_awaited()
    main.app.state.resources.postgres_db.get_agent.assert_not_awaited()


@pytest.mark.asyncio
async def test_flag_on_missing_workspace_uses_claimed_atomic_preflight(
    collaborators, monkeypatch
):
    job = _job("failed", workspace_status="failed")
    main.app.state.resources.postgres_db.get_job.return_value = job
    monkeypatch.setattr(
        main.app.state.resources.settings, "completion_commands_enabled", True
    )
    monkeypatch.setattr(
        main.app.state.resources.completion_control_boundary, "guard", AsyncMock()
    )
    claim = SimpleNamespace(claim_id="00000000-0000-0000-0000-000000000301")
    claim_control = AsyncMock(return_value=claim)
    monkeypatch.setattr(
        main.app.state.resources.completion_control_boundary, "claim", claim_control
    )

    result = await control_seams.assign_job_to_agent(MagicMock(), JOB_ID, AGENT_ID)

    assert result["status"] == "queued"
    claim_control.assert_awaited_once_with(job, source="manual_assign_workspace")
    main.app.state.resources.postgres_db.prepare_pinned_job_for_workspace_resume.assert_awaited_once_with(
        JOB_ID,
        "workspace_container",
        expected_status="failed",
        completion_control_claim_id=claim.claim_id,
        lift_operator_pause_hold="",
    )
    main.app.state.resources.postgres_db.shed_workspace_context.assert_not_awaited()
    main.app.state.resources.postgres_db.queue_job_for_resume.assert_not_awaited()
    main.app.state.resources.postgres_db.get_agent.assert_not_awaited()


@pytest.mark.asyncio
async def test_flag_on_live_workspace_claims_before_agent_post(
    collaborators, monkeypatch
):
    job = _job("failed", workspace_status="ready")
    main.app.state.resources.postgres_db.get_job.return_value = job
    main.app.state.resources.postgres_db.get_agent.return_value = _agent()
    monkeypatch.setattr(
        main.app.state.resources.settings, "completion_commands_enabled", True
    )
    monkeypatch.setattr(
        main.app.state.resources.completion_control_boundary, "guard", AsyncMock()
    )
    order: list[str] = []
    main.app.state.resources.postgres_db.claim_job_for_agent.side_effect = (
        lambda *_args, **_kwargs: order.append("claim") or True
    )
    collaborators.dispatch.side_effect = (
        lambda *_args, **_kwargs: order.append("post") or True
    )

    result = await control_seams.assign_job_to_agent(MagicMock(), JOB_ID, AGENT_ID)

    assert result["status"] == "assigned"
    assert order == ["claim", "post"]
    main.app.state.resources.postgres_db.claim_job_for_agent.assert_awaited_once_with(
        JOB_ID,
        AGENT_ID,
        completion_commands_enabled=True,
        allow_failed=True,
        lift_operator_pause_hold="",
    )


@pytest.mark.asyncio
async def test_manual_assign_waits_for_legacy_runtime_adoption_before_claim(
    collaborators, monkeypatch
):
    job = _job("created", workspace_status="ready")
    job["context"]["workspace_container"].update(
        {"provisioner": "k8s", "pod_ip": "10.42.0.17"}
    )
    job["context"]["workspace_container"].pop("_runtime_incarnation")
    main.app.state.resources.postgres_db.get_job.return_value = job
    monkeypatch.setattr(
        main.app.state.resources.completion_control_boundary, "guard", AsyncMock()
    )
    prepare = AsyncMock(
        return_value=("wait", job, "kubernetes_attestation_unavailable")
    )
    monkeypatch.setattr(
        job_workspace_authority_module, "prepare_job_workspace_runtime", prepare
    )

    with pytest.raises(fastapi_module.HTTPException) as raised:
        await control_seams.assign_job_to_agent(MagicMock(), JOB_ID, AGENT_ID)

    assert raised.value.status_code == 409
    assert raised.value.detail["code"] == "workspace_runtime_adoption_pending"
    assert raised.value.detail["retryable"] is True
    prepare.assert_awaited_once_with(job, dependencies=ANY)
    main.app.state.resources.postgres_db.claim_job_for_agent.assert_not_awaited()
    main.app.state.resources.postgres_db.get_agent.assert_not_awaited()
    collaborators.dispatch.assert_not_awaited()


class TestManualAssignWorkspacePreflight:
    @pytest.mark.asyncio
    async def test_stateless_job_rejects_direct_assignment(self, collaborators):
        job = _job("created", workspace_status="ready")
        job["execution_lane"] = "stateless"
        main.app.state.resources.postgres_db.get_job.return_value = job

        with pytest.raises(fastapi_module.HTTPException) as exc:
            await control_seams.assign_job_to_agent(MagicMock(), JOB_ID, AGENT_ID)

        assert exc.value.status_code == 409
        main.app.state.resources.postgres_db.get_agent.assert_not_awaited()
        collaborators.dispatch.assert_not_awaited()
        collaborators.resume.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_created_job_without_workspace_is_queued(self, collaborators):
        main.app.state.resources.postgres_db.get_job.return_value = _job("created")

        result = await control_seams.assign_job_to_agent(MagicMock(), JOB_ID, AGENT_ID)

        assert result["status"] == "queued"
        assert "not reserved" in result["message"]
        main.app.state.resources.postgres_db.shed_workspace_context.assert_awaited_once_with(
            JOB_ID, "workspace_container", expected_status="created"
        )
        main.app.state.resources.postgres_db.queue_job_for_resume.assert_not_awaited()
        main.app.state.resources.postgres_db.get_agent.assert_not_awaited()
        collaborators.dispatch.assert_not_awaited()
        job_dispatcher_module.trigger_dispatch.assert_called_once_with(dependencies=ANY)

    @pytest.mark.asyncio
    async def test_failed_job_without_workspace_is_made_dispatchable(
        self, collaborators
    ):
        main.app.state.resources.postgres_db.get_job.return_value = _job(
            "failed", workspace_status="failed"
        )

        result = await control_seams.assign_job_to_agent(MagicMock(), JOB_ID, AGENT_ID)

        assert result["status"] == "queued"
        main.app.state.resources.postgres_db.queue_job_for_resume.assert_awaited_once_with(
            JOB_ID, expected_status="failed", lift_operator_pause_hold=""
        )
        main.app.state.resources.postgres_db.get_agent.assert_not_awaited()
        job_dispatcher_module.trigger_dispatch.assert_called_once_with(dependencies=ANY)

    @pytest.mark.asyncio
    async def test_live_workspace_still_allows_direct_admin_override(
        self, collaborators
    ):
        main.app.state.resources.postgres_db.get_job.return_value = _job(
            "created", workspace_status="ready"
        )
        main.app.state.resources.postgres_db.get_agent.return_value = _agent()

        result = await control_seams.assign_job_to_agent(MagicMock(), JOB_ID, AGENT_ID)

        assert result == {
            "status": "assigned",
            "agent_id": AGENT_ID,
            "job_id": JOB_ID,
        }
        main.app.state.resources.postgres_db.shed_workspace_context.assert_not_awaited()
        main.app.state.resources.postgres_db.claim_job_for_agent.assert_awaited_once_with(
            JOB_ID,
            AGENT_ID,
            completion_commands_enabled=False,
            allow_failed=True,
            lift_operator_pause_hold="",
        )
        collaborators.dispatch.assert_awaited_once()
        job_dispatcher_module.trigger_dispatch.assert_not_called()


class TestAssignLaneChoice:
    """Paused jobs only take /job/resume when a checkpoint proves they ran.

    A paused-but-never-started job routed down /job/resume starts brief-less
    (knowledge-base/knowledge/issues/fresh_job_dispatched_as_resume_skips_seeding.md).
    """

    @pytest.mark.asyncio
    async def test_paused_with_checkpoint_uses_resume_lane(
        self, collaborators, monkeypatch
    ):
        monkeypatch.setattr(
            main.app.state.resources.postgres_db,
            "job_has_checkpoint",
            AsyncMock(return_value=True),
        )
        main.app.state.resources.postgres_db.get_job.return_value = _job(
            "paused", workspace_status="ready"
        )
        main.app.state.resources.postgres_db.get_agent.return_value = _agent()

        result = await control_seams.assign_job_to_agent(MagicMock(), JOB_ID, AGENT_ID)

        assert result["status"] == "assigned"
        collaborators.resume.assert_awaited_once()
        collaborators.dispatch.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_paused_never_started_job_uses_the_fresh_lane(
        self, collaborators, monkeypatch
    ):
        monkeypatch.setattr(
            main.app.state.resources.postgres_db,
            "job_has_checkpoint",
            AsyncMock(return_value=False),
        )
        main.app.state.resources.postgres_db.get_job.return_value = _job(
            "paused", workspace_status="ready"
        )
        main.app.state.resources.postgres_db.get_agent.return_value = _agent()

        result = await control_seams.assign_job_to_agent(MagicMock(), JOB_ID, AGENT_ID)

        assert result["status"] == "assigned"
        collaborators.dispatch.assert_awaited_once()
        collaborators.resume.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_a_job_that_was_never_paused_is_not_probed(
        self, collaborators, monkeypatch
    ):
        probe = AsyncMock(return_value=True)
        db = main.app.state.resources.postgres_db
        monkeypatch.setattr(db, "job_has_checkpoint", probe)
        db.get_job.return_value = _job("created", workspace_status="ready")
        db.get_agent.return_value = _agent()

        result = await control_seams.assign_job_to_agent(MagicMock(), JOB_ID, AGENT_ID)

        assert result["status"] == "assigned"
        collaborators.dispatch.assert_awaited_once()
        probe.assert_not_awaited()


class TestPinnedDispatchDefenseInDepth:
    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "helper_name", ["dispatch_job_to_agent", "resume_job_on_agent"]
    )
    async def test_legacy_adoption_waits_before_agent_network(
        self, helper_name, monkeypatch
    ):
        job = _job("paused", workspace_status="ready")
        job["context"]["workspace_container"].update(
            {"provisioner": "k8s", "pod_ip": "10.42.0.17"}
        )
        job["context"]["workspace_container"].pop("_runtime_incarnation")
        prepare = AsyncMock(
            return_value=("wait", job, "kubernetes_attestation_unavailable")
        )
        monkeypatch.setattr(
            job_workspace_authority_module, "prepare_job_workspace_runtime", prepare
        )
        network = MagicMock(side_effect=AssertionError("agent I/O attempted"))
        monkeypatch.setattr(httpx, "AsyncClient", network)

        assert await getattr(control_seams, helper_name)(job, _agent()) is False

        prepare.assert_awaited_once_with(job, dependencies=ANY)
        network.assert_not_called()

    @pytest.mark.asyncio
    async def test_fresh_helper_refuses_stateless_job_before_network(self):
        job = _job("created", workspace_status="ready")
        job["execution_lane"] = "stateless"
        assert await control_seams.dispatch_job_to_agent(job, _agent()) is False

    @pytest.mark.asyncio
    async def test_resume_helper_refuses_stateless_job_before_network(self):
        job = _job("paused", workspace_status="ready")
        job["execution_lane"] = "stateless"
        assert await control_seams.resume_job_on_agent(job, _agent()) is False

    @pytest.mark.asyncio
    async def test_fresh_helper_refuses_redispatch_circuit_trip_before_network(self):
        job = _job("paused", workspace_status="ready")
        job["context"]["_lease_recovery"] = {
            "state": "tripped",
            "unchanged_recoveries": 3,
        }
        assert await control_seams.dispatch_job_to_agent(job, _agent()) is False

    @pytest.mark.asyncio
    async def test_resume_helper_refuses_redispatch_circuit_trip_before_network(self):
        job = _job("paused", workspace_status="ready")
        job["context"]["_lease_recovery"] = {
            "state": "tripped",
            "unchanged_recoveries": 3,
        }
        assert await control_seams.resume_job_on_agent(job, _agent()) is False


# =============================================================================
# A job whose own workspace needs the wake goes to the dispatcher, not an agent
# =============================================================================

POD_UID = "11111111-1111-4111-8111-111111111111"
ASLEEP = "Workspace asleep — queued; it is restored before the agent continues"
HELD_MESSAGE = "Workspace could not be restored — Resume the job to try again"
KEPT = "Workspace was being put to sleep — queued; it is kept"
#: As the answer for a job without a live workspace says.
NOT_RESERVED = "The requested agent was not reserved."

LIVE_POD = {
    "provisioner": "k8s",
    "status": "ready",
    "host": "workspace-test.svc",
    "pod_ip": "10.42.0.17",
    "port": 30022,
    "_runtime_incarnation": POD_UID,
}
# The row a failed restore leaves: the new Pod as its creation published it.
UNRESTORED_POD = {**LIVE_POD, "_snapshot_restore_required": True}
SUSPENDED = {
    "provisioner": "k8s",
    "status": "suspended",
    "suspended_at": "2026-12-01T10:00:00+00:00",
    "_runtime_incarnation": POD_UID,
    "_snapshot_restore_required": True,
}
HELD = {
    "attempts": 5,
    "last_error": "snapshot extraction failed on restore",
    "held": True,
    "held_at": "2026-12-01T11:00:00+00:00",
}
# The record the job-end teardown leaves: the Pod is gone, its UID and the
# marker of a restore that ran when the job ended stay.
DELETED_WITH_THE_MARKER = {
    "provisioner": "k8s",
    "status": "deleted",
    "_runtime_incarnation": POD_UID,
    "_snapshot_restore_required": True,
}
OPEN_RELEASE = {
    "release_id": "8a3f0f53-5a10-4c5e-9d43-6f1c2f0d0a11",
    "phase": "quiesced",
    "wait_status": "paused",
    "episode_id": "1f0c6a59-3a38-4c63-8d7c-0b1d0e9f2b22",
    "episode_revision": 3,
    "runtime_incarnation": POD_UID,
    "workspace_generation": "5d0b5d1e-4c0e-4a4b-9a4e-2c9c3f1e3b33",
    "ssh_host_key_fingerprint": "SHA256:fixture",
    "recorded_at": "2026-12-01T10:00:00+00:00",
}


def _assignable(collaborators, monkeypatch, *, commands: bool, **context) -> dict:
    """A paused pinned job and a ready agent; the live authority adopted."""
    job = _job("paused")
    job["context"].update(context)
    db = main.app.state.resources.postgres_db
    db.get_job.return_value = job
    db.get_agent.return_value = _agent()
    monkeypatch.setattr(db, "job_has_checkpoint", AsyncMock(return_value=True))
    monkeypatch.setattr(
        main.app.state.resources.settings, "completion_commands_enabled", commands
    )
    boundary = main.app.state.resources.completion_control_boundary
    monkeypatch.setattr(boundary, "guard", AsyncMock())
    monkeypatch.setattr(
        boundary,
        "claim",
        AsyncMock(return_value=SimpleNamespace(claim_id=POD_UID)),
    )
    monkeypatch.setattr(
        job_workspace_authority_module,
        "prepare_job_workspace_runtime",
        AsyncMock(side_effect=lambda job, **_: ("proceed", job, None)),
    )
    return job


class TestManualAssignmentThroughTheWake:
    @pytest.mark.asyncio
    @pytest.mark.parametrize("commands", [False, True], ids=["commands_off", "on"])
    @pytest.mark.parametrize(
        ("context", "message"),
        [
            ({"workspace_container": UNRESTORED_POD}, ASLEEP),
            ({"workspace_container": SUSPENDED}, ASLEEP),
            (
                {"workspace_container": UNRESTORED_POD, "workspace_restore": HELD},
                HELD_MESSAGE,
            ),
            ({"workspace_container": LIVE_POD, "idle_release": OPEN_RELEASE}, KEPT),
        ],
        ids=["not_restored", "asleep", "held", "under_a_release"],
    )
    async def test_manual_assignment_does_not_claim_a_job_under_restore(
        self, collaborators, monkeypatch, context, message, commands
    ):
        job = _assignable(collaborators, monkeypatch, commands=commands, **context)
        db = main.app.state.resources.postgres_db
        reset = AsyncMock()

        with (
            patch("orchestrator.services.job_controls.reset_restore_hold", reset),
            patch(
                "orchestrator.services.job_workspace_restore_record.reset_restore_hold",
                reset,
            ),
        ):
            result = await control_seams.assign_job_to_agent(
                MagicMock(), JOB_ID, AGENT_ID
            )

        assert result == {
            "status": "queued",
            "job_id": JOB_ID,
            "message": f"{message}. {NOT_RESERVED}",
        }
        db.claim_job_for_agent.assert_not_awaited()
        collaborators.dispatch.assert_not_awaited()
        collaborators.resume.assert_not_awaited()
        # The workspace record is kept: the dispatcher's wake works from it.
        db.shed_workspace_context.assert_not_awaited()
        db.prepare_pinned_job_for_workspace_resume.assert_not_awaited()
        main.app.state.resources.completion_control_boundary.claim.assert_not_awaited()
        db.queue_job_for_resume.assert_awaited_once_with(
            JOB_ID,
            expected_status="paused",
            lift_operator_pause_hold="",
            **({"completion_commands_enabled": True} if commands else {}),
        )
        # Only the Resume control resets a hold.
        reset.assert_not_awaited()
        if "workspace_restore" in context:
            assert job["context"]["workspace_restore"]["held"] is True
        job_dispatcher_module.trigger_dispatch.assert_called_once_with(dependencies=ANY)

    @pytest.mark.asyncio
    @pytest.mark.parametrize("commands", [False, True], ids=["commands_off", "on"])
    @pytest.mark.parametrize(
        "context",
        [
            {
                "workspace_container": LIVE_POD,
                "idle_release": {**OPEN_RELEASE, "phase": "released"},
            },
            # A restore made the current Pod; the record left over names the
            # Pod the release deleted, which the wake leaves alone.
            {
                "workspace_container": {
                    **LIVE_POD,
                    "_runtime_incarnation": "22222222-2222-4222-8222-222222222222",
                    "_snapshot_restore_required": False,
                },
                "idle_release": {**OPEN_RELEASE, "phase": "settling"},
            },
        ],
        ids=["released_record", "open_record_of_another_pod"],
    )
    async def test_a_healthy_job_is_unchanged(
        self, collaborators, monkeypatch, commands, context
    ):
        _assignable(collaborators, monkeypatch, commands=commands, **context)
        db = main.app.state.resources.postgres_db

        result = await control_seams.assign_job_to_agent(MagicMock(), JOB_ID, AGENT_ID)

        assert result == {"status": "assigned", "agent_id": AGENT_ID, "job_id": JOB_ID}
        db.claim_job_for_agent.assert_awaited_once_with(
            JOB_ID,
            AGENT_ID,
            completion_commands_enabled=commands,
            allow_failed=True,
            lift_operator_pause_hold="",
        )
        collaborators.resume.assert_awaited_once()
        db.queue_job_for_resume.assert_not_awaited()

    @pytest.mark.asyncio
    @pytest.mark.parametrize("commands", [False, True], ids=["commands_off", "on"])
    async def test_a_failed_job_whose_pod_went_with_it_is_queued_for_a_new_workspace(
        self, collaborators, monkeypatch, commands
    ):
        # The job failed while a restore and a release of its Pod were open;
        # the job-end teardown deleted the Pod and left the marker and the
        # release record. Neither holds the job: it takes the path of a job
        # without a live workspace, not the wake's.
        job = _assignable(
            collaborators,
            monkeypatch,
            commands=commands,
            workspace_container=DELETED_WITH_THE_MARKER,
            idle_release=OPEN_RELEASE,
        )
        job["status"] = "failed"
        db = main.app.state.resources.postgres_db

        result = await control_seams.assign_job_to_agent(MagicMock(), JOB_ID, AGENT_ID)

        assert result == {
            "status": "queued",
            "job_id": JOB_ID,
            "message": (
                "No live sandbox workspace; queued for automatic provisioning "
                f"and assignment. {NOT_RESERVED}"
            ),
        }
        db.claim_job_for_agent.assert_not_awaited()
        db.get_agent.assert_not_awaited()
        collaborators.dispatch.assert_not_awaited()
        collaborators.resume.assert_not_awaited()
        boundary = main.app.state.resources.completion_control_boundary
        if commands:
            boundary.claim.assert_awaited_once_with(
                job, source="manual_assign_workspace"
            )
            db.prepare_pinned_job_for_workspace_resume.assert_awaited_once_with(
                JOB_ID,
                "workspace_container",
                expected_status="failed",
                completion_control_claim_id=POD_UID,
                lift_operator_pause_hold="",
            )
            db.shed_workspace_context.assert_not_awaited()
            db.queue_job_for_resume.assert_not_awaited()
        else:
            boundary.claim.assert_not_awaited()
            db.shed_workspace_context.assert_awaited_once_with(
                JOB_ID, "workspace_container", expected_status="failed"
            )
            db.queue_job_for_resume.assert_awaited_once_with(
                JOB_ID, expected_status="failed", lift_operator_pause_hold=""
            )
            db.prepare_pinned_job_for_workspace_resume.assert_not_awaited()
        job_dispatcher_module.trigger_dispatch.assert_called_once_with(dependencies=ANY)


# =============================================================================
# A workspace the agent rebuilds from Git arms its notice
# =============================================================================

#: The record a settled delete of the job's Pod leaves, and the binding its
#: creation wrote: its home was an ``emptyDir``, so the agent clones again.
GONE_POD = {
    "provisioner": "k8s",
    "status": "deleted",
    "_runtime_incarnation": POD_UID,
}
EMPTY_DIR = {"backing_id": f"k8s-pod:srw:{POD_UID}"}


def _git_restore_lines(caplog) -> list[str]:
    return [
        record.getMessage()
        for record in caplog.records
        if "git_restore_used" in record.getMessage()
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize("commands", [False, True], ids=["commands_off", "on"])
async def test_manual_assignment_and_the_resume_dispatch_arm_the_same_notice(
    collaborators, monkeypatch, caplog, commands
):
    job = _assignable(
        collaborators,
        monkeypatch,
        commands=commands,
        workspace_container=GONE_POD,
        _workspace_binding=EMPTY_DIR,
    )
    job["repo_name"] = "r"
    db = main.app.state.resources.postgres_db
    success = AsyncMock()

    with (
        patch(
            "orchestrator.services.job_workspace_restore_record.record_restore_success",
            success,
        ),
        caplog.at_level(logging.WARNING, logger="shared.git_restore_deprecation"),
    ):
        result = await control_seams.assign_job_to_agent(MagicMock(), JOB_ID, AGENT_ID)

    # The assignment answers and queues as before.
    assert result == {
        "status": "queued",
        "job_id": JOB_ID,
        "message": (
            "No live sandbox workspace; queued for automatic provisioning "
            f"and assignment. {NOT_RESERVED}"
        ),
    }
    db.claim_job_for_agent.assert_not_awaited()
    if commands:
        db.prepare_pinned_job_for_workspace_resume.assert_awaited_once()
        db.shed_workspace_context.assert_not_awaited()
    else:
        db.shed_workspace_context.assert_awaited_once_with(
            JOB_ID, "workspace_container", expected_status=job["status"]
        )
        db.queue_job_for_resume.assert_awaited_once_with(
            JOB_ID, expected_status=job["status"], lift_operator_pause_hold=""
        )
    job_dispatcher_module.trigger_dispatch.assert_called_once_with(dependencies=ANY)
    success.assert_awaited_once_with(
        db, job_id=JOB_ID, source="git", disk=None, saved_copy=False
    )
    assert _git_restore_lines(caplog) == [
        f"git_restore_used path=JobAssignmentOperations.assign owner={JOB_ID}"
    ]
