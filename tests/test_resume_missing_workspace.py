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
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from tests import _b09_control_seams as control_seams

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
        shed.assert_awaited_once_with(job["id"], "vm")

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


# =============================================================================
# A job whose own workspace needs the wake goes through the dispatcher
# =============================================================================

JOB_ID = "4435994d-b029-444d-8a3c-26c64abd456a"
AGENT_ID = "c5651fce-c097-419c-822e-ada39c8c9d43"
RESTORE_POD = "00000000-0000-0000-0000-000000000902"
ASLEEP = "Workspace asleep — queued; it is restored before the agent continues"
RETRYING = "Workspace could not be restored — trying again"
KEPT = "Workspace was being put to sleep — queued; it is kept"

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
    return _operations(tmp_path, store=store, completion_commands_enabled=commands)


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
            None,
            expected_status=job["status"],
            lift_operator_pause_hold="",
            keep_workspace_container=True,
        )
        store.queue_job_for_resume.assert_not_awaited()
    else:
        store.queue_job_for_resume.assert_awaited_once_with(
            JOB_ID,
            None,
            expected_status=job["status"],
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
                JOB_ID, user={"id": "user-a"}, job=job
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
                JOB_ID, user={"id": "user-a"}, job=job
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
            JOB_ID, user={"id": "user-a"}, job=job
        )

        assert result == {"status": "resumed", "job_id": JOB_ID, "agent_id": AGENT_ID}
        store = operations.dependencies.store
        store.claim_job_for_agent.assert_awaited_once()
        operations.dependencies.resume_job_on_agent.assert_awaited_once()
        store.queue_job_for_resume.assert_not_awaited()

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
                JOB_ID, user={"id": "user-a"}, job=job
            )

        assert result == {"status": "queued", "message": ASLEEP, "job_id": JOB_ID}
        reset.assert_not_awaited()
        _assert_queued_for_the_wake(operations, job, lane=lane)
