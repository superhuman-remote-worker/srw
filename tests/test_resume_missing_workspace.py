"""Resume must not ship a workspace-backed job that has no workspace address.

``_resume_job_on_agent`` injects ``workspace.remote`` only when the job's
context says the workspace is already live — ``context.vm.status == 'ready'``
with an ``ssh_host``, or ``context.workspace_container.status == 'ready'`` with
a host. Neither block has an else. When the workspace never came up (or was
reaped), injection is silently skipped while the job's own config_override
still says ``workspace.backend='vm'``, so the agent receives a backend with no
host to dial and dies at ``init_workspace`` (src/agent.py:1896) with a
misleading "no workspace.remote config was provided".

Nothing in the resume path provisions anything — only the dispatcher does — so
such a job must be queued for dispatch instead of pushed at an agent. That is
what job 4435994d hit: VM provisioning failed, Resume was clicked, and the
resume burned an agent and overwrote the original diagnostic error.

Mirrors the plain-unit style of tests/test_resume_stale_agent_requeue.py.
"""

from __future__ import annotations

import json
import logging
from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import ANY, AsyncMock, MagicMock, patch

import pytest
from fastapi import HTTPException

from orchestrator.application import controls as controls_composition
from orchestrator.schemas.job_controls import JobResumeRequest
from orchestrator.services import job_control_delivery as job_control_delivery_module
from shared.phase_boundary_approval import (
    PHASE_APPROVAL_CAPABILITY,
    PHASE_APPROVAL_KEY,
)
from shared.workspace_restore_notice import GIT_NOTICE, KEPT_NOTICE, RESTORED_NOTICE
from tests import _b09_control_seams as control_seams

# The whole successful pinned resume, as its payload tests drive it. The
# fixtures are found by name, so the two that ``resume_collaborators`` uses
# are imported too.
from tests.test_resume_endpoint_delegation import (  # noqa: F401
    JOB_ID as DELIVERED_JOB_ID,
    _agent as _delivery_agent,
    _FakeAsyncClient,
    _job as _delivery_job,
    _posted_payload,
    fake_conn,
    injector,
    resume_collaborators,
)

VM_JOB = {"config_override": {"workspace": {"backend": "vm"}}}
SANDBOX_JOB = {"config_override": {"workspace": {"backend": "sandbox"}}}

RUNTIME_ID = "00000000-0000-0000-0000-000000000901"
READY_VM = {
    "status": "ready",
    "ssh_host": "100.64.0.7",
    "ssh_port": 22,
    "provision_generation": RUNTIME_ID,
}
READY_CONTAINER = {
    "status": "ready",
    "host": "workspace-abc.svc",
    "port": 22,
    "_runtime_incarnation": RUNTIME_ID,
}


def _job(base: dict, **context) -> dict:
    return {**base, "context": context}


class TestResumeMissingWorkspace:
    """Which workspace a resume would ship without an address, if any."""

    def test_vm_job_with_no_vm_context(self):
        assert control_seams.resume_missing_workspace(_job(VM_JOB)) == "vm"

    def test_vm_job_whose_provisioning_failed(self):
        """The job 4435994d shape: context.vm holds an error, never an ssh_host."""

        job = _job(
            VM_JOB, vm={"status": "failed", "error": "while scanning a simple key"}
        )
        assert control_seams.resume_missing_workspace(job) == "vm"

    def test_vm_job_ready_but_without_ssh_host(self):
        job = _job(VM_JOB, vm={"status": "ready"})
        assert control_seams.resume_missing_workspace(job) == "vm"

    def test_healthy_vm_job_is_resumable(self):
        assert control_seams.resume_missing_workspace(_job(VM_JOB, vm=READY_VM)) is None

    def test_sandbox_job_with_no_container(self):
        assert control_seams.resume_missing_workspace(_job(SANDBOX_JOB)) == "sandbox"

    def test_sandbox_job_whose_container_was_reaped(self):
        job = _job(SANDBOX_JOB, workspace_container={"status": "deleted"})
        assert control_seams.resume_missing_workspace(job) == "sandbox"

    def test_sandbox_job_ready_but_without_host(self):
        job = _job(SANDBOX_JOB, workspace_container={"status": "ready"})
        assert control_seams.resume_missing_workspace(job) == "sandbox"

    def test_healthy_sandbox_job_is_resumable(self):
        job = _job(SANDBOX_JOB, workspace_container=READY_CONTAINER)
        assert control_seams.resume_missing_workspace(job) is None

    def test_healthy_sandbox_job_via_pod_ip_is_resumable(self):
        """The container block accepts pod_ip as a fallback for host."""

        job = _job(
            SANDBOX_JOB,
            workspace_container={
                "status": "ready",
                "pod_ip": "10.1.2.3",
                "_runtime_incarnation": RUNTIME_ID,
            },
        )
        assert control_seams.resume_missing_workspace(job) is None

    @pytest.mark.parametrize("backend", ["virtual", "none"])
    def test_lite_tiers_need_no_workspace(self, backend):
        """virtual/none run with no workspace pod at all — never block them."""

        job = _job({"config_override": {"workspace": {"backend": backend}}})
        assert control_seams.resume_missing_workspace(job) is None

    def test_context_may_arrive_as_a_json_string(self):
        """asyncpg hands context back as raw JSON; the helpers must cope."""

        job = {**VM_JOB, "context": json.dumps({"vm": READY_VM})}
        assert control_seams.resume_missing_workspace(job) is None

    def test_config_override_may_arrive_as_a_json_string(self):
        job = {
            "config_override": json.dumps({"workspace": {"backend": "vm"}}),
            "context": {},
        }
        assert control_seams.resume_missing_workspace(job) == "vm"


class TestResumeJobOnAgentRefusesWorkspacelessJob:
    """The guard must fire before any DB or HTTP work is done."""

    @pytest.mark.asyncio
    async def test_returns_false_without_doing_any_work(self):
        """False is _resume_job_on_agent's 'caller should queue' contract.

        Asserting the return value alone would pass vacuously — the function
        already returns False for a workspaceless job today, because its first
        DB call throws into the broad except. So this pins the thing that
        actually changes: the guard fires BEFORE any work, leaving the job's
        datasources (and everything downstream of them) untouched.
        """
        import orchestrator.main as om

        job = {
            "id": "4435994d-b029-444d-8a3c-26c64abd456a",
            "config_override": {"workspace": {"backend": "vm"}},
            "context": {"vm": {"status": "failed", "error": "boom"}},
        }
        agent = {"id": "c5651fce-c097-419c-822e-ada39c8c9d43", "pod_ip": "10.42.0.9"}

        resolve = AsyncMock(return_value=[])
        shed = AsyncMock(return_value=True)
        with (
            patch.object(
                om.app.state.resources.postgres_db,
                "resolve_datasources_for_job",
                resolve,
            ),
            patch.object(
                om.app.state.resources.postgres_db, "shed_workspace_context", shed
            ),
        ):
            assert await control_seams.resume_job_on_agent(job, agent) is False

        resolve.assert_not_called()
        # Sheds the parked context so the dispatcher re-provisions rather than
        # re-parking — otherwise the dispatcher's own resume path would bounce
        # this job every tick without ever rebuilding the workspace.
        shed.assert_awaited_once_with(job["id"], "vm", expected_status="processing")

    @pytest.mark.asyncio
    async def test_still_refuses_when_the_shed_fails(self):
        """A shed error must not escape — callers expect a bool, not a raise.

        The guard runs outside this function's try/except, and the dispatcher's
        call site does not wrap it, so a DB hiccup here would otherwise take out
        the dispatch loop.
        """
        import orchestrator.main as om

        job = {
            "id": "4435994d-b029-444d-8a3c-26c64abd456a",
            "config_override": {"workspace": {"backend": "vm"}},
            "context": {"vm": {"status": "failed"}},
        }
        agent = {"id": "c5651fce-c097-419c-822e-ada39c8c9d43", "pod_ip": "10.42.0.9"}

        shed = AsyncMock(side_effect=RuntimeError("Not connected to database"))
        with patch.object(
            om.app.state.resources.postgres_db, "shed_workspace_context", shed
        ):
            assert await control_seams.resume_job_on_agent(job, agent) is False

    @pytest.mark.asyncio
    async def test_flag_on_refusal_does_not_shed_after_dispatch_claim(self):
        import orchestrator.main as om

        job = {
            "id": "4435994d-b029-444d-8a3c-26c64abd456a",
            "config_override": {"workspace": {"backend": "vm"}},
            "context": {"vm": {"status": "failed"}},
        }
        agent = {
            "id": "c5651fce-c097-419c-822e-ada39c8c9d43",
            "pod_ip": "10.42.0.9",
        }
        shed = AsyncMock()
        with (
            patch.object(
                om.app.state.resources.settings, "completion_commands_enabled", True
            ),
            patch.object(
                om.app.state.resources.postgres_db, "shed_workspace_context", shed
            ),
        ):
            assert await control_seams.resume_job_on_agent(job, agent) is False

        shed.assert_not_awaited()

    @pytest.mark.asyncio
    @pytest.mark.parametrize("commands", [False, True], ids=["commands_off", "on"])
    async def test_manual_assignment_and_the_resume_dispatch_arm_the_same_notice(
        self, caplog, commands
    ):
        """The dispatcher's resume of a job whose Pod is gone and whose home
        was an ``emptyDir``: the agent rebuilds it from Git, and is told so.
        The manual assignment's half is in
        tests/test_manual_assign_workspace_preflight.py."""
        import orchestrator.main as om

        pod = "00000000-0000-0000-0000-000000000903"
        job = {
            "id": "4435994d-b029-444d-8a3c-26c64abd456a",
            "status": "paused",
            "execution_lane": "pinned",
            "repo_name": "r",
            **SANDBOX_JOB,
            "context": {
                "workspace_container": {
                    "provisioner": "k8s",
                    "status": "deleted",
                    "_runtime_incarnation": pod,
                },
                "_workspace_binding": {"backing_id": f"k8s-pod:srw:{pod}"},
            },
        }
        agent = {"id": "c5651fce-c097-419c-822e-ada39c8c9d43", "pod_ip": "10.42.0.9"}
        shed = AsyncMock(return_value=True)
        success = AsyncMock()

        with (
            patch.object(
                om.app.state.resources.settings, "completion_commands_enabled", commands
            ),
            patch.object(
                om.app.state.resources.postgres_db, "shed_workspace_context", shed
            ),
            patch(
                "orchestrator.services.job_workspace_restore_record."
                "record_restore_success",
                success,
            ),
            caplog.at_level(logging.WARNING, logger="shared.git_restore_deprecation"),
        ):
            assert await control_seams.resume_job_on_agent(job, agent) is False

        # The branch refuses and sheds as before.
        if commands:
            shed.assert_not_awaited()
        else:
            shed.assert_awaited_once_with(
                job["id"], "workspace_container", expected_status="processing"
            )
        success.assert_awaited_once_with(
            om.app.state.resources.postgres_db,
            job_id=job["id"],
            source="git",
            disk=None,
            saved_copy=False,
        )
        assert [
            record.getMessage()
            for record in caplog.records
            if "git_restore_used" in record.getMessage()
        ] == [f"git_restore_used path=resume_job_on_agent owner={job['id']}"]


# =============================================================================
# A job whose own workspace needs the wake goes through the dispatcher
# =============================================================================

JOB_ID = "4435994d-b029-444d-8a3c-26c64abd456a"
AGENT_ID = "c5651fce-c097-419c-822e-ada39c8c9d43"
RESTORE_POD = "00000000-0000-0000-0000-000000000902"
ASLEEP = "Workspace asleep — queued; it is restored before the agent continues"
RETRYING = "Workspace could not be restored — trying again"
KEPT = "Workspace was being put to sleep — queued; it is kept"
#: Text queued for a job waiting for the wake is appended, with this reason.
APPENDED = (
    "This job waited for its workspace before it could continue. Every message "
    "that arrived while it waited is included below, oldest first."
)

SUSPENDED_CONTAINER = {
    "provisioner": "k8s",
    "status": "suspended",
    "suspended_at": "2026-12-01T10:00:00+00:00",
    "_runtime_incarnation": RUNTIME_ID,
    "_snapshot_restore_required": True,
}
# The row a failed restore leaves: the new Pod as its creation published it.
UNRESTORED_CONTAINER = {
    "provisioner": "k8s",
    "status": "ready",
    "host": "workspace-abc.svc",
    "pod_ip": "10.42.0.17",
    "port": 22,
    "_runtime_incarnation": RESTORE_POD,
    "_snapshot_restore_required": True,
}
LIVE_CONTAINER = {**READY_CONTAINER, "provisioner": "k8s", "pod_ip": "10.42.0.17"}
HELD = {
    "attempts": 5,
    "last_error": "snapshot extraction failed on restore",
    "held": True,
    "held_at": "2026-12-01T11:00:00+00:00",
}


def _open_release(phase: str = "quiesced") -> dict:
    return {
        "release_id": "8a3f0f53-5a10-4c5e-9d43-6f1c2f0d0a11",
        "phase": phase,
        "wait_status": "pending_review",
        "episode_id": "1f0c6a59-3a38-4c63-8d7c-0b1d0e9f2b22",
        "episode_revision": 3,
        "runtime_incarnation": RUNTIME_ID,
        "workspace_generation": "5d0b5d1e-4c0e-4a4b-9a4e-2c9c3f1e3b33",
        "ssh_host_key_fingerprint": "SHA256:fixture",
        "recorded_at": "2026-12-01T10:00:00+00:00",
    }


def _waiting_job(lane: str = "pinned", **context) -> dict:
    return {
        "id": JOB_ID,
        "status": "pending_review",
        "execution_lane": lane,
        "assigned_agent_id": AGENT_ID,
        "priority": 0,
        "user_id": "user-a",
        **SANDBOX_JOB,
        "context": context,
    }


def _resume_operations(tmp_path, *, commands: bool = False):
    from tests.test_job_control_operations import _operations

    store = MagicMock()
    store.get_agent = AsyncMock(
        return_value={"id": AGENT_ID, "status": "ready", "pod_ip": "10.42.1.9"}
    )
    store.list_agents = AsyncMock(return_value=[])
    store.claim_job_for_agent = AsyncMock(return_value=True)
    store.merge_job_context = AsyncMock()
    store.shed_workspace_context = AsyncMock(return_value=True)
    store.queue_job_for_resume = AsyncMock(return_value=True)
    store.prepare_pinned_job_for_workspace_resume = AsyncMock(return_value=True)
    store.prepare_stateless_job_for_workspace_resume = AsyncMock(return_value=True)
    store.queue_stateless_job_for_resume = AsyncMock(return_value=True)
    store.resume_pinned_job_in_process = AsyncMock(return_value=True)
    return _operations(tmp_path, store=store, completion_commands_enabled=commands)


FEEDBACK = JobResumeRequest(feedback="Use a shorter text.")


def _feedback_merge(lane: str) -> dict:
    """What a Resume with ``FEEDBACK`` queues for its job."""
    merge = {
        "queued_feedback": FEEDBACK.feedback,
        "queued_feedback_reason": (
            "This job was frozen for review; a reviewer resumed it with the "
            "feedback below."
        ),
    }
    if lane == "pinned":
        merge["queued_feedback_delivery_id"] = ANY
    return merge


def _assert_queued_for_the_wake(operations, job: dict, *, lane: str) -> None:
    """Queued with the workspace kept; no agent, no shed, no claim."""
    store = operations.dependencies.store
    operations.dependencies.resume_job_on_agent.assert_not_awaited()
    store.claim_job_for_agent.assert_not_awaited()
    store.shed_workspace_context.assert_not_awaited()
    store.prepare_pinned_job_for_workspace_resume.assert_not_awaited()
    store.queue_stateless_job_for_resume.assert_not_awaited()
    operations.dependencies.completion_control.claim.assert_not_awaited()
    if lane == "stateless":
        # The preflight keeps the queue unit closed until the dispatcher's
        # wake has restored the workspace or dropped the record.
        store.prepare_stateless_job_for_workspace_resume.assert_awaited_once_with(
            JOB_ID,
            "workspace_container",
            _feedback_merge(lane),
            expected_status=job["status"],
            append_queued_feedback_reason=APPENDED,
            lift_operator_pause_hold="",
            keep_workspace_container=True,
        )
        store.queue_job_for_resume.assert_not_awaited()
    else:
        store.queue_job_for_resume.assert_awaited_once_with(
            JOB_ID,
            _feedback_merge(lane),
            expected_status=job["status"],
            append_queued_feedback_reason=APPENDED,
            lift_operator_pause_hold="",
        )
        store.prepare_stateless_job_for_workspace_resume.assert_not_awaited()
    operations.dependencies.trigger_dispatch.assert_called_once_with()


LANES = [("pinned", False), ("pinned", True), ("stateless", False)]


class TestResumeThroughTheWake:
    @pytest.mark.asyncio
    @pytest.mark.parametrize(("lane", "commands"), LANES)
    @pytest.mark.parametrize(
        "workspace",
        [SUSPENDED_CONTAINER, UNRESTORED_CONTAINER],
        ids=["suspended", "ready_with_the_marker"],
    )
    async def test_resume_of_a_held_workspace_answers_trying_again(
        self, tmp_path, lane, commands, workspace
    ):
        operations = _resume_operations(tmp_path, commands=commands)
        job = _waiting_job(lane, workspace_container=workspace, workspace_restore=HELD)
        reset = AsyncMock(return_value=True)

        with patch("orchestrator.services.job_controls.reset_restore_hold", reset):
            result = await operations.resume_job_internal(
                JOB_ID, user={"id": "user-a"}, job=job, request=FEEDBACK
            )

        reset.assert_awaited_once_with(operations.dependencies.store, job_id=JOB_ID)
        assert result == {"status": "queued", "message": RETRYING, "job_id": JOB_ID}
        _assert_queued_for_the_wake(operations, job, lane=lane)

    @pytest.mark.asyncio
    @pytest.mark.parametrize(("lane", "commands"), LANES)
    async def test_resume_during_a_release_goes_through_the_dispatcher(
        self, tmp_path, lane, commands
    ):
        operations = _resume_operations(tmp_path, commands=commands)
        job = _waiting_job(
            lane, workspace_container=LIVE_CONTAINER, idle_release=_open_release()
        )
        reset = AsyncMock()

        with patch("orchestrator.services.job_controls.reset_restore_hold", reset):
            result = await operations.resume_job_internal(
                JOB_ID, user={"id": "user-a"}, job=job, request=FEEDBACK
            )

        assert result == {"status": "queued", "message": KEPT, "job_id": JOB_ID}
        reset.assert_not_awaited()
        _assert_queued_for_the_wake(operations, job, lane=lane)

    @pytest.mark.asyncio
    async def test_without_the_record_the_direct_resume_is_unchanged(self, tmp_path):
        operations = _resume_operations(tmp_path)
        # A release that finished on another Pod leaves no open record.
        job = _waiting_job(
            workspace_container=LIVE_CONTAINER,
            idle_release={**_open_release(), "phase": "released"},
        )

        result = await operations.resume_job_internal(
            JOB_ID, user={"id": "user-a"}, job=job, request=FEEDBACK
        )

        assert result == {"status": "resumed", "job_id": JOB_ID, "agent_id": AGENT_ID}
        store = operations.dependencies.store
        store.claim_job_for_agent.assert_awaited_once()
        operations.dependencies.resume_job_on_agent.assert_awaited_once()
        store.queue_job_for_resume.assert_not_awaited()

    @pytest.mark.asyncio
    @pytest.mark.parametrize("lane", ["pinned", "stateless"])
    async def test_a_release_record_of_another_pod_does_not_hold_the_resume(
        self, tmp_path, lane
    ):
        operations = _resume_operations(tmp_path)
        # A restore made the current Pod; the record left over names the Pod
        # the release deleted. The wake leaves it alone and answers READY.
        job = _waiting_job(
            lane,
            workspace_container={
                **LIVE_CONTAINER,
                "_runtime_incarnation": RESTORE_POD,
                "_snapshot_restore_required": False,
            },
            idle_release=_open_release("settling"),
        )

        result = await operations.resume_job_internal(
            JOB_ID, user={"id": "user-a"}, job=job, request=FEEDBACK
        )

        store = operations.dependencies.store
        store.prepare_stateless_job_for_workspace_resume.assert_not_awaited()
        if lane == "pinned":
            assert result == {
                "status": "resumed",
                "job_id": JOB_ID,
                "agent_id": AGENT_ID,
            }
            operations.dependencies.resume_job_on_agent.assert_awaited_once()
            store.queue_job_for_resume.assert_not_awaited()
        else:
            assert result == {
                "status": "queued",
                "message": "Stateless job queued for worker claim",
                "job_id": JOB_ID,
            }
            store.queue_stateless_job_for_resume.assert_awaited_once()

    @pytest.mark.asyncio
    @pytest.mark.parametrize(("lane", "commands"), LANES)
    async def test_resume_of_a_workspace_that_is_not_restored_goes_through_the_dispatcher(
        self, tmp_path, lane, commands
    ):
        operations = _resume_operations(tmp_path, commands=commands)
        job = _waiting_job(lane, workspace_container=UNRESTORED_CONTAINER)
        # Resume counts the Pod as live: the missing-workspace branch never
        # sees it.
        assert control_seams.resume_missing_workspace(job) is None
        reset = AsyncMock()

        with patch("orchestrator.services.job_controls.reset_restore_hold", reset):
            result = await operations.resume_job_internal(
                JOB_ID, user={"id": "user-a"}, job=job, request=FEEDBACK
            )

        assert result == {"status": "queued", "message": ASLEEP, "job_id": JOB_ID}
        reset.assert_not_awaited()
        _assert_queued_for_the_wake(operations, job, lane=lane)

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("context", "message"),
        [
            (
                {"workspace_container": {**LIVE_CONTAINER, "status": "restoring"}},
                ASLEEP,
            ),
            (
                {
                    "workspace_container": {
                        **LIVE_CONTAINER,
                        "status": "retiring_process_zero",
                    }
                },
                ASLEEP,
            ),
            (
                {
                    "workspace_container": {**LIVE_CONTAINER, "status": "restoring"},
                    "idle_release": _open_release(),
                },
                ASLEEP,
            ),
            (
                {
                    "workspace_container": UNRESTORED_CONTAINER,
                    "idle_release": _open_release(),
                },
                ASLEEP,
            ),
            (
                {
                    "workspace_container": LIVE_CONTAINER,
                    "idle_release": _open_release(),
                },
                KEPT,
            ),
            # A settling release has captured the workspace and is taking its
            # Pod down: the wake finishes it, and the workspace is restored.
            (
                {
                    "workspace_container": LIVE_CONTAINER,
                    "idle_release": _open_release("settling"),
                },
                ASLEEP,
            ),
        ],
        ids=[
            "restoring",
            "retiring_process_zero",
            "restoring_under_a_release",
            "not_restored_under_a_release",
            "running_under_a_release",
            "running_under_a_settling_release",
        ],
    )
    async def test_only_a_running_workspace_under_a_release_is_kept(
        self, tmp_path, context, message
    ):
        operations = _resume_operations(tmp_path)
        job = _waiting_job(**context)

        result = await operations.resume_job_internal(
            JOB_ID, user={"id": "user-a"}, job=job, request=FEEDBACK
        )

        assert result == {"status": "queued", "message": message, "job_id": JOB_ID}
        _assert_queued_for_the_wake(operations, job, lane="pinned")


# =============================================================================
# A reply, an approval or an automatic resume goes through the dispatcher too
# =============================================================================

ROUTE_ID = "6d1f3b8e-2f4a-4c1e-9b7d-3a5e8c0f1d44"
CLAIM_ID = "0b6f4f2e-8a1d-4e4b-9c3a-1f2e3d4c5b66"
REPLY = "Use the staging database, not production."
REPLY_REASON = (
    "This job froze waiting for a reply to its outbound message; the reply "
    "below answers it."
)

PHASE_FREEZE = {
    "status": "pending_review",
    "freeze_type": "phase_boundary",
    "timestamp": "2026-12-23T13:05:00.123456",
    "phase_type": "tactical",
    "phase_number": 1,
    "job_id": JOB_ID,
}
#: What a pinned job's agent is told: the stop that was approved, exactly.
APPROVED = {
    PHASE_APPROVAL_KEY: {
        "phase_type": "tactical",
        "phase_number": 1,
        "timestamp": "2026-12-23T13:05:00.123456",
    }
}


def _job_for(control: str, lane: str, **context) -> dict:
    """A released job's row as each control finds it: no agent assigned."""
    job = {**_waiting_job(lane, **context), "assigned_agent_id": None}
    if control == "reply":
        job["status"] = "waiting_for_reply"
        job["freeze_data"] = {"thread_id": "thread-1", "route_id": ROUTE_ID}
    elif control == "approval":
        job["freeze_data"] = dict(PHASE_FREEZE)
    else:
        job["freeze_data"] = {
            "freeze_type": "vm_upgrade_required",
            "command": "sudo apt-get install jq",
        }
    return job


def _control_operations(tmp_path, job: dict, *, commands: bool):
    """Resume's operations, with what the three other controls read."""
    operations = _resume_operations(tmp_path, commands=commands)
    store = operations.dependencies.store
    store.get_job = AsyncMock(return_value=job)
    # The pinned "resume without VM" writes its row through a raw statement.
    store.connection = AsyncMock()
    store.connection.execute = AsyncMock(return_value="UPDATE 1")

    @asynccontextmanager
    async def acquire():
        yield store.connection

    @asynccontextmanager
    async def transaction():
        yield

    store.acquire = acquire
    store.connection.transaction = transaction
    store._completion_resume_blocked_on_conn = AsyncMock(return_value=False)
    operations.dependencies.subjob_output.resolve_job_repo = AsyncMock(
        return_value=("repo", "job/branch")
    )
    if commands:
        control = operations.dependencies.completion_control
        control.claim = AsyncMock(return_value=SimpleNamespace(claim_id=CLAIM_ID))

        def guard(command_id=None, owner=None, control_claim=None):
            # The real boundary's answer with completion commands on.
            values = {"completion_commands_enabled": True}
            if control_claim is not None:
                values["completion_control_claim_id"] = str(control_claim.claim_id)
            return values

        control.resume_guard_kwargs = MagicMock(side_effect=guard)
    return operations


async def _run_control(control: str, operations, job: dict):
    with patch(
        "orchestrator.services.vm_idle_lifecycle.VMIdleLifecycleStore.schema_available",
        AsyncMock(return_value=False),
    ):
        if control == "reply":
            return await operations.internal_resume_job(
                JOB_ID,
                REPLY,
                REPLY_REASON,
                expected_status=job["status"],
                expected_route_id=ROUTE_ID,
            )
        if control == "approval":
            return await operations.approve_job_internal(
                JOB_ID, user={"id": "reviewer"}, job=job
            )
        return await operations.resume_job_without_vm_internal(
            JOB_ID, decided_by="alice", reason="not needed", denied=False
        )


def _answered(control: str, result) -> None:
    """Each control answers what it answers today for a job it queued."""
    if control == "reply":
        assert result is True
    elif control == "approval":
        assert result["status"] == "approved_continue"
    else:
        assert result["status"] == "resumed_without_vm"


def _write_args(write, *, preflight: bool = False) -> tuple[dict | None, dict]:
    """The context merge and the keywords of one queue write.

    ``preflight``: the write is the stateless workspace preflight, whose
    second argument names the workspace record.
    """
    args = write.await_args.args
    assert args[0] == JOB_ID
    if preflight:
        assert args[1] == "workspace_container"
        args = args[1:]
    return (args[1] if len(args) > 1 else None), write.await_args.kwargs


def _assert_queued_through_the_wake(
    operations, job: dict, *, control: str, lane: str, commands: bool
) -> dict | None:
    """Queued for the dispatcher with the workspace record kept; nothing runs.

    Returns the context merge the job was queued with.
    """
    store = operations.dependencies.store
    operations.dependencies.resume_job_on_agent.assert_not_awaited()
    store.claim_job_for_agent.assert_not_awaited()
    store.resume_pinned_job_in_process.assert_not_awaited()
    store.shed_workspace_context.assert_not_awaited()
    store.prepare_pinned_job_for_workspace_resume.assert_not_awaited()
    store.connection.execute.assert_not_awaited()
    # This queue makes the stateless worker batch runnable at once.
    store.queue_stateless_job_for_resume.assert_not_awaited()
    # Text queued behind one not delivered yet is appended to it.
    expected = {
        "expected_status": job["status"],
        "append_queued_feedback_reason": APPENDED,
    }
    if control == "reply":
        expected["expected_route_id"] = ROUTE_ID
    if commands:
        expected["completion_commands_enabled"] = True
        if control != "reply":
            expected["completion_control_claim_id"] = CLAIM_ID
    if lane == "stateless":
        # The workspace preflight: the worker batch stays closed until the
        # dispatcher's wake has restored the workspace and admitted the job.
        write = store.prepare_stateless_job_for_workspace_resume
        expected["keep_workspace_container"] = True
        store.queue_job_for_resume.assert_not_awaited()
    else:
        write = store.queue_job_for_resume
        store.prepare_stateless_job_for_workspace_resume.assert_not_awaited()
    write.assert_awaited_once()
    merge, kwargs = _write_args(write, preflight=lane == "stateless")
    assert kwargs == expected
    operations.dependencies.trigger_dispatch.assert_called_once_with()
    operations.dependencies.completion_control.abort.assert_not_awaited()
    return merge


def _assert_text_kept(control: str, lane: str, merge: dict | None) -> None:
    if control == "reply":
        assert merge["queued_feedback"] == REPLY
        assert merge["queued_feedback_reason"] == REPLY_REASON
    elif control == "approval":
        assert merge == (APPROVED if lane == "pinned" else None)
    else:
        assert "WITHOUT a VM" in merge["queued_feedback"]
        assert merge["sudo_denial"]["denied"] is False


CONTROLS = ["reply", "approval", "resume_without_vm"]


class TestOtherControlsThroughTheWake:
    async def _under_restore(self, tmp_path, control, lane, commands, **context):
        job = _job_for(control, lane, **context)
        operations = _control_operations(tmp_path, job, commands=commands)
        reset = AsyncMock()
        with patch("orchestrator.services.job_controls.reset_restore_hold", reset):
            result = await _run_control(control, operations, job)
        _answered(control, result)
        reset.assert_not_awaited()
        merge = _assert_queued_through_the_wake(
            operations, job, control=control, lane=lane, commands=commands
        )
        _assert_text_kept(control, lane, merge)
        return job, merge

    @pytest.mark.asyncio
    @pytest.mark.parametrize(("lane", "commands"), LANES)
    async def test_a_reply_to_a_job_under_restore_goes_through_the_dispatcher(
        self, tmp_path, lane, commands
    ):
        await self._under_restore(
            tmp_path,
            "reply",
            lane,
            commands,
            workspace_container=UNRESTORED_CONTAINER,
        )

    @pytest.mark.asyncio
    @pytest.mark.parametrize(("lane", "commands"), LANES)
    async def test_an_approval_of_a_job_under_restore_goes_through_the_dispatcher(
        self, tmp_path, lane, commands
    ):
        await self._under_restore(
            tmp_path,
            "approval",
            lane,
            commands,
            workspace_container=UNRESTORED_CONTAINER,
        )

    @pytest.mark.asyncio
    @pytest.mark.parametrize(("lane", "commands"), LANES)
    async def test_resume_without_vm_of_a_job_under_restore_goes_through_the_dispatcher(
        self, tmp_path, lane, commands
    ):
        await self._under_restore(
            tmp_path,
            "resume_without_vm",
            lane,
            commands,
            workspace_container=UNRESTORED_CONTAINER,
        )

    @pytest.mark.asyncio
    @pytest.mark.parametrize("control", CONTROLS)
    @pytest.mark.parametrize(("lane", "commands"), LANES)
    async def test_a_reply_does_not_reset_a_hold(
        self, tmp_path, control, lane, commands
    ):
        # Only the Resume control resets a hold: an automatic resume that did
        # would retry a failing restore for ever.
        job, merge = await self._under_restore(
            tmp_path,
            control,
            lane,
            commands,
            workspace_container=UNRESTORED_CONTAINER,
            workspace_restore=HELD,
        )
        assert "workspace_restore" not in (merge or {})
        assert job["context"]["workspace_restore"]["held"] is True

    @pytest.mark.asyncio
    @pytest.mark.parametrize(("lane", "commands"), LANES)
    async def test_a_reply_during_a_possible_quiesce_goes_through_the_dispatcher(
        self, tmp_path, lane, commands
    ):
        await self._under_restore(
            tmp_path,
            "reply",
            lane,
            commands,
            workspace_container=LIVE_CONTAINER,
            idle_release=_open_release(),
        )

    @pytest.mark.asyncio
    @pytest.mark.parametrize("control", CONTROLS)
    @pytest.mark.parametrize(("lane", "commands"), LANES)
    async def test_a_healthy_job_is_unchanged(self, tmp_path, control, lane, commands):
        # A released record of another Pod leaves no open record.
        job = _job_for(
            control,
            lane,
            workspace_container=LIVE_CONTAINER,
            idle_release={**_open_release(), "phase": "released"},
        )
        operations = _control_operations(tmp_path, job, commands=commands)

        result = await _run_control(control, operations, job)

        _answered(control, result)
        store = operations.dependencies.store
        store.prepare_stateless_job_for_workspace_resume.assert_not_awaited()
        guard = {"completion_commands_enabled": True} if commands else {}
        claimed = {"completion_control_claim_id": CLAIM_ID} if commands else {}
        if lane == "stateless":
            queued = store.queue_stateless_job_for_resume
            queued.assert_awaited_once()
            merge, kwargs = _write_args(queued)
            assert kwargs["expected_status"] == job["status"]
            assert (kwargs["priority"], kwargs["fair_key"]) == (0, "user-a")
            if control == "reply":
                assert merge == {
                    "queued_feedback": REPLY,
                    "queued_feedback_reason": REPLY_REASON,
                }
                assert kwargs["expected_route_id"] == ROUTE_ID
            elif control == "approval":
                assert kwargs == {
                    "priority": 0,
                    "fair_key": "user-a",
                    "expected_status": "pending_review",
                    "idle_phase_source_snapshot": None,
                    **guard,
                    **claimed,
                }
            else:
                assert merge["sudo_denial"]["denied"] is False
            store.queue_job_for_resume.assert_not_awaited()
        elif control == "reply":
            store.queue_job_for_resume.assert_awaited_once()
            merge, kwargs = _write_args(store.queue_job_for_resume)
            assert merge["queued_feedback"] == REPLY
            assert kwargs == {
                "expected_status": "waiting_for_reply",
                "expected_route_id": ROUTE_ID,
                **guard,
            }
        elif control == "approval" and not commands:
            # The pinned agent is still parked in-process and resumes directly.
            store.resume_pinned_job_in_process.assert_awaited_once_with(
                JOB_ID, APPROVED, expected_status="pending_review"
            )
            store.queue_job_for_resume.assert_not_awaited()
        elif control == "approval":
            store.queue_job_for_resume.assert_awaited_once_with(
                JOB_ID, APPROVED, expected_status="pending_review", **guard, **claimed
            )
        else:
            # One raw statement parks the pinned job for the dispatcher.
            store.connection.execute.assert_awaited_once()
            store.queue_job_for_resume.assert_not_awaited()


# =============================================================================
# The approval of a phase boundary reaches the pinned agent
# =============================================================================


class TestPhaseApproval:
    @pytest.mark.asyncio
    @pytest.mark.parametrize("asleep", [False, True])
    @pytest.mark.parametrize(("lane", "commands"), LANES)
    async def test_a_resume_without_feedback_is_refused_and_writes_nothing(
        self, tmp_path, lane, commands, asleep
    ):
        """Going on with the next phase takes an approval."""
        container = UNRESTORED_CONTAINER if asleep else LIVE_CONTAINER
        job = _job_for("approval", lane, workspace_container=container)
        operations = _control_operations(tmp_path, job, commands=commands)

        with pytest.raises(HTTPException) as refused:
            await operations.resume_job_internal(JOB_ID, user={"id": "user-a"}, job=job)

        assert refused.value.status_code == 422
        assert refused.value.detail["code"] == "feedback_required"
        store = operations.dependencies.store
        store.queue_job_for_resume.assert_not_awaited()
        store.queue_stateless_job_for_resume.assert_not_awaited()
        store.prepare_stateless_job_for_workspace_resume.assert_not_awaited()
        store.merge_job_context.assert_not_awaited()
        operations.dependencies.resume_job_on_agent.assert_not_awaited()
        operations.dependencies.completion_control.claim.assert_not_awaited()

    @pytest.mark.asyncio
    @pytest.mark.parametrize("commands", [False, True])
    async def test_a_resume_with_feedback_is_no_approval(self, tmp_path, commands):
        job = _job_for("approval", "pinned", workspace_container=LIVE_CONTAINER)
        operations = _control_operations(tmp_path, job, commands=commands)

        await operations.resume_job_internal(
            JOB_ID,
            user={"id": "user-a"},
            job=job,
            request=JobResumeRequest(feedback="Use a shorter text."),
        )

        merge = _write_args(operations.dependencies.store.queue_job_for_resume)[0]
        assert merge["queued_feedback"] == "Use a shorter text."
        assert PHASE_APPROVAL_KEY not in merge

    @pytest.mark.asyncio
    async def test_a_direct_resume_with_feedback_delivers_no_older_approval(
        self, tmp_path
    ):
        job = {
            **_job_for(
                "approval", "pinned", workspace_container=LIVE_CONTAINER, **APPROVED
            ),
            "assigned_agent_id": AGENT_ID,
        }
        operations = _control_operations(tmp_path, job, commands=False)

        await operations.resume_job_internal(
            JOB_ID,
            user={"id": "user-a"},
            job=job,
            request=JobResumeRequest(feedback="Use a shorter text."),
        )

        delivered = operations.dependencies.resume_job_on_agent.await_args.args[0]
        assert delivered["context"]["queued_feedback"] == "Use a shorter text."
        assert PHASE_APPROVAL_KEY not in delivered["context"]

    @pytest.mark.asyncio
    @pytest.mark.usefixtures("resume_collaborators")
    @pytest.mark.parametrize("supported", [True, False])
    async def test_only_an_agent_that_knows_the_key_gets_it(
        self, monkeypatch, supported
    ):
        """An older agent of a VM job hashes the resume without a key it does
        not know, and would refuse it."""
        import orchestrator.main as om

        target = await controls_composition.prepare_pinned_job_mutation_target()
        monkeypatch.setattr(
            controls_composition,
            "prepare_pinned_job_mutation_target",
            AsyncMock(
                return_value=target._replace(
                    capabilities=(
                        {PHASE_APPROVAL_CAPABILITY: True} if supported else {}
                    )
                )
            ),
        )

        assert (
            await control_seams.resume_job_on_agent(
                _delivery_job(context=dict(APPROVED)), _delivery_agent()
            )
            is True
        )

        payload = _posted_payload()
        if supported:
            assert payload[PHASE_APPROVAL_KEY] == APPROVED[PHASE_APPROVAL_KEY]
        else:
            assert PHASE_APPROVAL_KEY not in payload
        # It stays on the job: an agent that dies before it used the approval
        # must not lose it, and it is good for that one stop only.
        dropped = om.app.state.resources.postgres_db.delete_job_context_keys
        assert all(PHASE_APPROVAL_KEY not in str(c) for c in dropped.await_args_list)

    @pytest.mark.asyncio
    @pytest.mark.usefixtures("resume_collaborators")
    async def test_a_resume_without_an_approval_carries_none(self):
        assert await control_seams.resume_job_on_agent(
            _delivery_job(), _delivery_agent()
        )
        assert PHASE_APPROVAL_KEY not in _posted_payload()


# =============================================================================
# The resume tells the agent once that its workspace came back (Task 5)
# =============================================================================

NOTICE_ID = "6f1c2f0d-0a11-4c5e-9d43-8a3f0f535a10"


def _restore_record(source: str = "snapshot", *, pending: bool = True) -> dict:
    """``context.workspace_restore`` as a restore or a dropped release arms it."""

    return {
        "attempts": 0,
        "last_error": None,
        "held": False,
        "held_at": None,
        "restored_at": "2026-12-01T12:00:00+00:00",
        "notice_pending": pending,
        "notice_id": NOTICE_ID,
        "source": source,
    }


@pytest.fixture
def clear_notice(monkeypatch):
    clear = AsyncMock(return_value=True)
    monkeypatch.setattr(job_control_delivery_module, "clear_restore_notice", clear)
    return clear


@pytest.mark.usefixtures("resume_collaborators")
class TestResumeCarriesTheWorkspaceNotice:
    """The two keys travel beside ``feedback`` in the resume payload; the
    agent's route copies them into the resume metadata."""

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("source", "text"),
        [("snapshot", RESTORED_NOTICE), ("kept", KEPT_NOTICE), ("git", GIT_NOTICE)],
    )
    async def test_resume_carries_a_pending_notice(self, clear_notice, source, text):
        import orchestrator.main as om

        job = _delivery_job(
            context={
                "workspace_restore": _restore_record(source),
                "queued_feedback": "the dev server is on 3001 now",
            }
        )

        assert await control_seams.resume_job_on_agent(job, _delivery_agent()) is True

        payload = _posted_payload()
        assert payload["workspace_notice"] == text
        assert payload["workspace_notice_id"] == NOTICE_ID
        assert payload["feedback"] == "the dev server is on 3001 now"
        clear_notice.assert_awaited_once()
        assert clear_notice.await_args.args == (om.app.state.resources.postgres_db,)
        assert clear_notice.await_args.kwargs == {
            "job_id": DELIVERED_JOB_ID,
            "notice_id": NOTICE_ID,
        }

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "context",
        [{}, {"workspace_restore": _restore_record(pending=False)}],
        ids=["no_record", "notice_already_told"],
    )
    async def test_resume_without_a_notice_is_unchanged(self, clear_notice, context):
        assert (
            await control_seams.resume_job_on_agent(
                _delivery_job(context=context), _delivery_agent()
            )
            is True
        )

        payload = _posted_payload()
        assert "workspace_notice" not in payload
        assert "workspace_notice_id" not in payload
        clear_notice.assert_not_awaited()

    @pytest.mark.asyncio
    @pytest.mark.parametrize("status", [409, 500])
    async def test_notice_stays_pending_when_the_agent_refuses(
        self, clear_notice, status
    ):
        _FakeAsyncClient.next_status = status

        assert (
            await control_seams.resume_job_on_agent(
                _delivery_job(context={"workspace_restore": _restore_record()}),
                _delivery_agent(),
            )
            is False
        )

        assert _posted_payload()["workspace_notice_id"] == NOTICE_ID
        clear_notice.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_notice_stays_pending_when_ownership_changed_after_acceptance(
        self, clear_notice, monkeypatch
    ):
        """A pause that won while the resume was in flight keeps its row,
        and the notice travels with the next resume."""

        import orchestrator.main as om

        monkeypatch.setattr(
            om.app.state.resources.postgres_db,
            "update_job_status",
            AsyncMock(return_value=False),
        )

        assert (
            await control_seams.resume_job_on_agent(
                _delivery_job(context={"workspace_restore": _restore_record()}),
                _delivery_agent(),
            )
            is False
        )
        clear_notice.assert_not_awaited()

    @pytest.mark.asyncio
    @pytest.mark.parametrize("confirmed", [True, False])
    async def test_with_completion_commands_the_confirmed_dispatch_clears_it(
        self, clear_notice, monkeypatch, confirmed
    ):
        import orchestrator.main as om

        confirm = AsyncMock(return_value=confirmed)
        monkeypatch.setattr(
            om.app.state.resources.settings, "completion_commands_enabled", True
        )
        monkeypatch.setattr(
            om.app.state.resources.postgres_db, "confirm_pinned_job_dispatch", confirm
        )

        assert (
            await control_seams.resume_job_on_agent(
                _delivery_job(context={"workspace_restore": _restore_record()}),
                _delivery_agent(),
            )
            is confirmed
        )

        confirm.assert_awaited_once()
        assert clear_notice.await_count == (1 if confirmed else 0)

    @pytest.mark.asyncio
    async def test_a_failed_clear_does_not_undo_the_accepted_resume(self, monkeypatch):
        """The agent has the notice; its delivery key keeps a second copy out."""

        monkeypatch.setattr(
            job_control_delivery_module,
            "clear_restore_notice",
            AsyncMock(side_effect=RuntimeError("database gone")),
        )

        assert (
            await control_seams.resume_job_on_agent(
                _delivery_job(context={"workspace_restore": _restore_record()}),
                _delivery_agent(),
            )
            is True
        )
