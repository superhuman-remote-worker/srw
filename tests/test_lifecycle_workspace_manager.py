"""Tests for WorkspaceInstanceManager (Phase 2a).

Covers list_instances (job + thread bound), drift, idle predicates,
snapshot/restore delegation, drain → delete, and dispatch between
job and thread workspace deletion.
"""

from __future__ import annotations

import logging
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from unittest.mock import AsyncMock, MagicMock, patch
from uuid import UUID

import asyncpg
import pytest

from orchestrator.services.completion_lifecycle import LifecycleActionPermit
from orchestrator.services.lifecycle import (
    Instance,
    InstanceLifecycleReconciler,
    StatefulInstanceManager,
    WorkspaceInstanceManager,
    expected_workspace_shas,
)
from orchestrator.services.container_provisioner import (
    WorkspaceCleanupOutcome,
    WorkspaceRuntimeAttestation,
    WorkspaceTeardownIdentity,
)
from orchestrator.services.job_workspace_wake import (
    WakeDependencies,
    WakeResult,
    WakeState,
)
from orchestrator.services.workspace_lifecycle import WorkspaceOwner


# =============================================================================
# Helpers
# =============================================================================


def _make_pod(name: str, labels: dict | None = None, phase: str = "Running"):
    pod = MagicMock()
    pod.metadata.name = name
    pod.metadata.labels = labels or {}
    pod.metadata.uid = "11111111-1111-4111-8111-111111111111"
    pod.status.phase = phase
    return pod


def _make_manager(
    pods: list | None = None,
    job_rows: dict | None = None,
    thread_rows: dict | None = None,
    k8s_available: bool = True,
    snapshot_available: bool = True,
    suspension_enabled: bool = True,
    shared_child_exists: bool = False,
    completion_commands_enabled: bool = False,
    completion_command_exists: bool = False,
    completion_control_active: bool = False,
):
    """Build a WorkspaceInstanceManager wrapping mocked dependencies.

    ``shared_child_exists`` backs the ``_live_shared_child_exists`` EXISTS
    query (``conn.fetchval``) used by the durable live-child reap guard.
    """
    container = MagicMock()
    container._k8s_available = k8s_available
    container._namespace = "test-ns"
    container._core_api = MagicMock()
    pod_list = MagicMock()
    pod_list.items = pods or []
    container._core_api.list_namespaced_pod.return_value = pod_list
    container.delete_workspace = AsyncMock(return_value=False)
    container.delete_workspace_with_outcome = AsyncMock()

    async def prepare_cleanup(_owner, **kwargs):
        return {
            "intent_generation": 7,
            "resources_captured_at": "2026-08-27T00:00:00+00:00",
            "reclaim_shared_resources": kwargs["reclaim_shared_resources"],
        }

    container.prepare_workspace_cleanup_intent = AsyncMock(side_effect=prepare_cleanup)
    container.reconcile_workspace_cleanup_intent = AsyncMock(
        return_value=WorkspaceCleanupOutcome("settled", 7)
    )
    container.delete_workspace_pvc = AsyncMock(return_value=True)
    container._delete_service = AsyncMock(return_value=True)
    container.capture_workspace_teardown_identity = AsyncMock(
        return_value=WorkspaceTeardownIdentity(
            pod_uid="11111111-1111-4111-8111-111111111111",
            pvc_uid="22222222-2222-4222-8222-222222222222",
            service_uid="33333333-3333-4333-8333-333333333333",
        )
    )
    container.capture_terminal_workspace_identity = AsyncMock(
        return_value=WorkspaceTeardownIdentity(
            pod_uid="11111111-1111-4111-8111-111111111111",
            pvc_uid="22222222-2222-4222-8222-222222222222",
            service_uid="33333333-3333-4333-8333-333333333333",
            pod_ip="10.0.0.7",
            ssh_host_key_fingerprint="SHA256:lifecycle-test",
        )
    )
    container.attest_workspace_runtime = AsyncMock(
        return_value=WorkspaceRuntimeAttestation(
            backing_id="k8s-pod:test-ns:11111111-1111-4111-8111-111111111111",
            workspace_generation="44444444-4444-4444-8444-444444444444",
            runtime_incarnation="11111111-1111-4111-8111-111111111111",
            ssh_host_key_fingerprint="SHA256:lifecycle-test",
            host="agent-workspace-j1.test-ns.svc",
            pod_ip="10.0.0.7",
        )
    )

    suspension = MagicMock()
    suspension.is_enabled = suspension_enabled
    suspension.restore_workspace = AsyncMock(return_value=True)
    suspension.restore_thread_workspace = AsyncMock(return_value=True)

    snapshot = MagicMock()
    snapshot.is_available = snapshot_available
    snapshot.capture_vm_snapshot = AsyncMock(return_value=True)

    db = AsyncMock()
    db.get_job = AsyncMock(side_effect=lambda jid: (job_rows or {}).get(jid))
    db.merge_workspace_container_context_if_runtime = AsyncMock(return_value=True)
    db.merge_thread_workspace_context_if_runtime = AsyncMock(return_value=True)
    db.acquire = MagicMock()
    conn = AsyncMock()

    async def _fetchrow(sql, *args):
        identity = str(args[0]) if args else ""
        if "UPDATE jobs" in sql and "RETURNING" in sql:
            return {"id": identity, "context": {}}
        if "job_completion_sweep_exclusions" in sql:
            return (
                {
                    "command_id": "44444444-4444-4444-8444-444444444444",
                    "route": "stand_down",
                }
                if completion_command_exists
                else None
            )
        if "FROM jobs" in sql:
            row = (job_rows or {}).get(identity)
            if row is None:
                return None
            return {
                "status": row.get("status"),
                "execution_lane": row.get("execution_lane") or "pinned",
                "context": row.get("context") or {},
                "control_active": completion_control_active,
            }
        return (thread_rows or {}).get(identity)

    conn.fetchrow = AsyncMock(side_effect=_fetchrow)
    tx = AsyncMock()
    tx.__aenter__ = AsyncMock(return_value=None)
    tx.__aexit__ = AsyncMock(return_value=False)
    conn.transaction = MagicMock(return_value=tx)

    async def _fetchval(sql, *_args):
        if "_completion_control_claim" in sql:
            return completion_control_active
        if "job_completion_commands" in sql:
            return completion_command_exists
        return shared_child_exists

    conn.fetchval = AsyncMock(side_effect=_fetchval)
    ctx = AsyncMock()
    ctx.__aenter__ = AsyncMock(return_value=conn)
    ctx.__aexit__ = AsyncMock(return_value=False)
    db.acquire.return_value = ctx

    router = MagicMock()
    router.enqueue_job = AsyncMock()
    mgr = WorkspaceInstanceManager(
        container_provisioner=container,
        suspension_service=suspension,
        snapshot_service=snapshot,
        db=db,
        completion_commands_enabled=completion_commands_enabled,
        completion_router=router if completion_commands_enabled else None,
    )
    mgr._test_completion_router = router
    return mgr, container, suspension, snapshot, db


def _assert_exact_workspace_delete(
    container: MagicMock,
    owner: WorkspaceOwner,
    runtime_uid: str = "11111111-1111-4111-8111-111111111111",
) -> None:
    container.prepare_workspace_cleanup_intent.assert_awaited_once()
    prepare = container.prepare_workspace_cleanup_intent.await_args
    assert prepare.args == (owner,)
    assert prepare.kwargs["expected_runtime_incarnation"] == runtime_uid
    assert prepare.kwargs["target_disposition"] in {"deleted", "suspended"}
    assert type(prepare.kwargs["reclaim_shared_resources"]) is bool
    assert "identity" not in prepare.kwargs
    container.reconcile_workspace_cleanup_intent.assert_awaited_once_with(
        owner,
        expected_runtime_incarnation=runtime_uid,
        intent_generation=7,
        respect_end_snapshot_hold=True,
    )
    container.delete_workspace.assert_not_awaited()
    container.delete_workspace_with_outcome.assert_not_awaited()
    container.capture_workspace_teardown_identity.assert_not_awaited()


async def _fake_to_thread(fn, *args, **kwargs):
    return fn(*args, **kwargs)


# =============================================================================
# expected_workspace_shas
# =============================================================================


class TestExpectedWorkspaceShas:
    def test_returns_empty_when_no_env(self, monkeypatch):
        monkeypatch.delenv("WORKSPACE_IMAGE", raising=False)
        assert expected_workspace_shas() == set()

    def test_returns_empty_when_tag_lacks_sha_prefix(self, monkeypatch):
        monkeypatch.setenv("WORKSPACE_IMAGE", "registry/workspace:latest")
        assert expected_workspace_shas() == set()

    def test_extracts_sha(self, monkeypatch):
        monkeypatch.setenv("WORKSPACE_IMAGE", "registry/workspace:sha-abc1234")
        assert expected_workspace_shas() == {"abc1234"}


# =============================================================================
# Protocol satisfaction
# =============================================================================


class TestProtocolSatisfaction:
    def test_implements_stateful_manager(self):
        mgr, *_ = _make_manager()
        assert isinstance(mgr, StatefulInstanceManager)


# =============================================================================
# list_instances
# =============================================================================


class TestListInstances:
    @pytest.mark.asyncio
    async def test_empty_when_k8s_unavailable(self):
        mgr, *_ = _make_manager(k8s_available=False)
        assert await mgr.list_instances() == []

    @pytest.mark.asyncio
    async def test_job_workspace_join(self):
        pod = _make_pod(
            "workspace-abc",
            labels={
                "srw/job-id": "job-uuid-1",
                "srw.io/component": "agent-workspace",
                "srw/build-sha": "sha1",
            },
        )
        job = {
            "id": "job-uuid-1",
            "status": "paused",
            "context": {
                "workspace_container": {
                    "status": "ready",
                    "pod_ip": "10.0.0.7",
                }
            },
        }
        mgr, *_ = _make_manager(pods=[pod], job_rows={"job-uuid-1": job})
        with patch(
            "orchestrator.services.lifecycle.workspace_manager.asyncio.to_thread",
            side_effect=_fake_to_thread,
        ):
            instances = await mgr.list_instances()
        assert len(instances) == 1
        inst = instances[0]
        assert inst.kind == "workspace"
        assert inst.id == "workspace-abc"
        assert inst.version == "sha1"
        assert inst.bound_to == "job-uuid-1"
        assert inst.metadata["job_status"] == "paused"
        assert inst.metadata["workspace_status"] == "ready"
        assert inst.metadata["pod_ip"] == "10.0.0.7"

    @pytest.mark.asyncio
    async def test_thread_workspace_uses_thread_table(self):
        # Legacy pre-migration pods carried BOTH srw/job-id and srw/thread-id
        # (the old job-id-slot-reuse hack). New pods carry only srw/thread-id,
        # but during a rolling deploy old dual-label pods still exist — the
        # manager must route them to the threads table (via srw/thread-id).
        pod = _make_pod(
            "ws-thread-xyz",
            labels={
                "srw/job-id": "thread-uuid-1",
                "srw/thread-id": "thread-uuid-1",
                "srw/component": "thread-workspace",
                "srw.io/component": "agent-workspace",
                "srw/build-sha": "sha2",
            },
        )
        thread_row = {
            "id": "thread-uuid-1",
            "status": "ended",
            "execution_lane": "pinned",
        }
        mgr, _, _, _, db = _make_manager(
            pods=[pod], thread_rows={"thread-uuid-1": thread_row}
        )
        with patch(
            "orchestrator.services.lifecycle.workspace_manager.asyncio.to_thread",
            side_effect=_fake_to_thread,
        ):
            instances = await mgr.list_instances()
        assert len(instances) == 1
        inst = instances[0]
        assert inst.bound_to == "thread-uuid-1"
        assert inst.metadata["thread_status"] == "ended"
        assert inst.metadata["execution_lane"] == "pinned"
        # Job table must NOT have been consulted for thread workspaces.
        db.get_job.assert_not_called()

    @pytest.mark.asyncio
    async def test_pod_without_db_row_still_listed(self):
        # A new workspace pod whose context hasn't been written yet still
        # appears in the listing — the manager just won't claim it idle.
        pod = _make_pod(
            "workspace-fresh",
            labels={
                "srw/job-id": "job-fresh",
                "srw.io/component": "agent-workspace",
            },
        )
        mgr, *_ = _make_manager(pods=[pod])
        with patch(
            "orchestrator.services.lifecycle.workspace_manager.asyncio.to_thread",
            side_effect=_fake_to_thread,
        ):
            instances = await mgr.list_instances()
        assert len(instances) == 1
        assert "job_status" not in instances[0].metadata


# =============================================================================
# Stateless thread lifecycle refusal
# =============================================================================


class TestStatelessThreadLifecycleRefusal:
    """The acknowledged terminal/loss protocol exclusively retires these pods."""

    @staticmethod
    def _pod(phase: str = "Running"):
        return _make_pod(
            "ws-thread-stateless",
            labels={
                "srw/thread-id": "thread-stateless",
                "srw.io/component": "agent-workspace",
            },
            phase=phase,
        )

    @staticmethod
    def _row(*, execution_lane: str = "stateless", turns: int = 0, snapshot_turns=None):
        return {
            "id": "thread-stateless",
            "status": "ended",
            "execution_lane": execution_lane,
            "total_turns": turns,
            "metadata": {
                "workspace_container": {
                    "status": "ready",
                    "pod_ip": "10.0.0.17",
                    "last_snapshot_turns": snapshot_turns,
                }
            },
        }

    @staticmethod
    def _empty_pvc_sweep(container):
        listed = MagicMock()
        listed.items = []
        container._core_api.list_namespaced_persistent_volume_claim.return_value = (
            listed
        )

    @staticmethod
    def _assert_no_effects(container, snapshot, db):
        snapshot.capture_vm_snapshot.assert_not_called()
        container.delete_workspace_with_outcome.assert_not_called()
        container.create_workspace.assert_not_called()
        container.delete_workspace_pvc.assert_not_called()
        container._delete_service.assert_not_called()
        db.merge_thread_workspace_context.assert_not_called()
        db.merge_workspace_container_context.assert_not_called()

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("turns", "snapshot_turns"),
        [(7, 2), (0, None)],
        ids=["dirty", "clean"],
    )
    async def test_ended_stateless_tick_has_no_reap_effects(
        self, monkeypatch, turns, snapshot_turns
    ):
        monkeypatch.delenv("WORKSPACE_IMAGE", raising=False)
        row = self._row(turns=turns, snapshot_turns=snapshot_turns)
        mgr, container, _, snapshot, db = _make_manager(
            pods=[self._pod()], thread_rows={"thread-stateless": row}
        )
        self._empty_pvc_sweep(container)
        mgr._tcp_probe = AsyncMock(return_value=True)

        with patch(
            "orchestrator.services.lifecycle.workspace_manager.asyncio.to_thread",
            side_effect=_fake_to_thread,
        ):
            report = await InstanceLifecycleReconciler([mgr]).tick()

        assert report["workspace"]["listed"] == 1
        assert report["workspace"]["unhealthy"] == 0
        assert report["workspace"]["reaped"] == 0
        assert report["workspace"]["reap_attempts"] == 0
        assert report["workspace"]["reap_forced"] == 0
        self._assert_no_effects(container, snapshot, db)

    @pytest.mark.asyncio
    async def test_unhealthy_stateless_tick_cannot_take_force_delete(self, monkeypatch):
        monkeypatch.delenv("WORKSPACE_IMAGE", raising=False)
        row = self._row(turns=3, snapshot_turns=1)
        mgr, container, _, snapshot, db = _make_manager(
            pods=[self._pod(phase="Failed")],
            thread_rows={"thread-stateless": row},
        )
        self._empty_pvc_sweep(container)

        with patch(
            "orchestrator.services.lifecycle.workspace_manager.asyncio.to_thread",
            side_effect=_fake_to_thread,
        ):
            report = await InstanceLifecycleReconciler([mgr]).tick()

        assert report["workspace"]["listed"] == 1
        assert report["workspace"]["unhealthy"] == 0
        self._assert_no_effects(container, snapshot, db)

    @pytest.mark.asyncio
    async def test_direct_legacy_mutators_are_belted(self):
        mgr, container, _, snapshot, db = _make_manager()
        inst = Instance(
            kind="workspace",
            id="ws-thread-stateless",
            bound_to="thread-stateless",
            metadata={
                "labels": {"srw/thread-id": "thread-stateless"},
                "execution_lane": "stateless",
                "thread_status": "ended",
                "pod_phase": "Failed",
                "pod_ip": "10.0.0.17",
                "total_turns": 7,
                "last_snapshot_turns": 2,
                "snapshot_attempts": 5,
            },
        )

        assert await mgr.is_healthy(inst) is True
        assert await mgr.is_idle(inst) is False
        assert await mgr.is_reapable(inst) is False
        await mgr.record_attempt(inst)
        assert await mgr.snapshot(inst) is None
        await mgr.give_up(inst, grace_s=0)
        await mgr.drain(inst, grace_s=0)
        await mgr.delete(inst, grace_s=0)

        self._assert_no_effects(container, snapshot, db)

    @pytest.mark.asyncio
    async def test_pinned_ended_dirty_thread_is_contained_without_capture_or_reap(
        self, monkeypatch
    ):
        monkeypatch.delenv("WORKSPACE_IMAGE", raising=False)
        row = self._row(execution_lane="pinned", turns=7, snapshot_turns=2)
        mgr, container, _, snapshot, _ = _make_manager(
            pods=[self._pod()], thread_rows={"thread-stateless": row}
        )
        self._empty_pvc_sweep(container)
        mgr._tcp_probe = AsyncMock(return_value=True)

        with patch(
            "orchestrator.services.lifecycle.workspace_manager.asyncio.to_thread",
            side_effect=_fake_to_thread,
        ):
            report = await InstanceLifecycleReconciler([mgr]).tick()

        assert report["workspace"]["reaped"] == 0
        snapshot.capture_vm_snapshot.assert_not_awaited()
        container.prepare_workspace_cleanup_intent.assert_not_awaited()
        container.delete_workspace_with_outcome.assert_not_awaited()


# =============================================================================
# Live-shared-child reap guard (durable fix)
# =============================================================================


class TestLiveSharedChildGuard:
    @staticmethod
    def _job_pod(job_id: str):
        return _make_pod(
            job_id if job_id.startswith("workspace-") else f"workspace-{job_id}",
            labels={
                "srw/job-id": job_id,
                "srw.io/component": "agent-workspace",
            },
        )

    @staticmethod
    def _conn(db):
        return db.acquire.return_value.__aenter__.return_value

    @pytest.mark.asyncio
    async def test_reviewing_pod_with_shared_child_flagged_not_reapable(self):
        # A 'reviewing' parent whose live pod is shared by a critic: the
        # EXISTS query returns true → has_live_shared_child → not reapable.
        pod = self._job_pod("parent1")
        job = {"id": "parent1", "status": "reviewing", "context": {}}
        mgr, *_ = _make_manager(
            pods=[pod], job_rows={"parent1": job}, shared_child_exists=True
        )
        with patch(
            "orchestrator.services.lifecycle.workspace_manager.asyncio.to_thread",
            side_effect=_fake_to_thread,
        ):
            (inst,) = await mgr.list_instances()
        assert inst.metadata["has_live_shared_child"] is True
        assert await mgr.is_reapable(inst) is False
        assert await mgr.is_idle(inst) is False

    @pytest.mark.asyncio
    async def test_reviewing_pod_without_shared_child_is_reapable(self):
        pod = self._job_pod("parent1")
        job = {"id": "parent1", "status": "reviewing", "context": {}}
        mgr, *_ = _make_manager(
            pods=[pod], job_rows={"parent1": job}, shared_child_exists=False
        )
        with patch(
            "orchestrator.services.lifecycle.workspace_manager.asyncio.to_thread",
            side_effect=_fake_to_thread,
        ):
            (inst,) = await mgr.list_instances()
        assert inst.metadata["has_live_shared_child"] is False
        assert await mgr.is_reapable(inst) is True

    @pytest.mark.asyncio
    @pytest.mark.parametrize("talks", [True, False])
    async def test_a_waiting_job_somebody_talks_to_is_not_reapable(self, talks):
        job = {"id": "parent1", "status": "waiting_for_reply", "context": {}}
        mgr, *_ = _make_manager(
            pods=[self._job_pod("parent1")], job_rows={"parent1": job}
        )
        with (
            patch(
                "orchestrator.services.lifecycle.workspace_manager.asyncio.to_thread",
                side_effect=_fake_to_thread,
            ),
            patch.object(mgr, "_live_talk_holds", AsyncMock(return_value=talks)),
        ):
            (inst,) = await mgr.list_instances()
        assert await mgr.is_reapable(inst) is not talks

    @pytest.mark.asyncio
    @pytest.mark.parametrize("made_of, saved", [("pod", True), ("vm", False)])
    async def test_an_archive_of_the_vm_does_not_save_the_old_container(
        self, made_of, saved
    ):
        # The Job was upgraded to a VM: both archives have the same record.
        snapshot = {"status": "available", "source_type": made_of}
        job = {"id": "up1", "status": "completed", "context": {"snapshot": snapshot}}
        mgr, *_ = _make_manager(pods=[self._job_pod("up1")], job_rows={"up1": job})
        with patch(
            "orchestrator.services.lifecycle.workspace_manager.asyncio.to_thread",
            side_effect=_fake_to_thread,
        ):
            (inst,) = await mgr.list_instances()
        assert await mgr.is_dirty(inst) is not saved

    @pytest.mark.asyncio
    async def test_processing_pod_skips_shared_child_query(self):
        # Not reapable by status → the guard is moot → don't spend a query.
        pod = self._job_pod("run1")
        job = {"id": "run1", "status": "processing", "context": {}}
        mgr, _, _, _, db = _make_manager(pods=[pod], job_rows={"run1": job})
        with patch(
            "orchestrator.services.lifecycle.workspace_manager.asyncio.to_thread",
            side_effect=_fake_to_thread,
        ):
            (inst,) = await mgr.list_instances()
        assert "has_live_shared_child" not in inst.metadata
        self._conn(db).fetchval.assert_not_called()

    @pytest.mark.asyncio
    async def test_query_passes_parent_id_and_pod_name(self):
        mgr, _, _, _, db = _make_manager(shared_child_exists=True)
        assert (
            await mgr._live_shared_child_exists("parent1", "workspace-parent1") is True
        )
        conn = self._conn(db)
        conn.fetchval.assert_awaited_once()
        args = conn.fetchval.await_args.args
        assert args[1] == "parent1"
        assert args[2] == "workspace-parent1"

    @pytest.mark.asyncio
    @pytest.mark.parametrize("pod_name", [None, ""])
    async def test_query_runs_without_pod_name(self, pod_name):
        # A child that inherits the workspace is matched by its flag, which
        # needs no pod name: the query still runs, with no name to match.
        mgr, _, _, _, db = _make_manager(shared_child_exists=True)
        assert await mgr._live_shared_child_exists("parent1", pod_name) is True
        conn = self._conn(db)
        conn.fetchval.assert_awaited_once()
        args = conn.fetchval.await_args.args
        assert args[1] == "parent1"
        assert args[2] is None

    @pytest.mark.asyncio
    async def test_query_fails_safe_on_db_error(self):
        # A transient DB error must NOT let the reaper delete a maybe-shared pod
        # (mirrors reap_orphans' "db error → don't delete"): assume shared.
        mgr, _, _, _, db = _make_manager()
        db.acquire = MagicMock(side_effect=RuntimeError("db down"))
        assert (
            await mgr._live_shared_child_exists("parent1", "workspace-parent1") is True
        )


# =============================================================================
# is_idle / is_healthy
# =============================================================================


class TestIsIdle:
    @pytest.mark.asyncio
    async def test_paused_job_is_idle_after_grace(self):
        # 'paused' is idle only once the warm grace has passed — a fresh pause
        # is often a human-wait (sudo/VM approval) and must stay warm. See
        # knowledge-base/knowledge/issues/vm_upgrade_pause_workspace_reaped_before_approval.md.
        mgr, *_ = _make_manager()
        inst = Instance(
            kind="workspace",
            id="x",
            metadata={
                "job_status": "paused",
                "job_updated_at": datetime.now(timezone.utc) - timedelta(hours=2),
            },
        )
        assert await mgr.is_idle(inst) is True

    @pytest.mark.asyncio
    async def test_freshly_paused_job_is_not_idle(self):
        mgr, *_ = _make_manager()
        inst = Instance(
            kind="workspace",
            id="x",
            metadata={
                "job_status": "paused",
                "job_updated_at": datetime.now(timezone.utc),
            },
        )
        assert await mgr.is_idle(inst) is False

    @pytest.mark.asyncio
    async def test_paused_job_with_unknown_age_is_not_idle(self):
        # Conservative: no timestamp → treat as inside the grace (never
        # destroy on missing data).
        mgr, *_ = _make_manager()
        inst = Instance(kind="workspace", id="x", metadata={"job_status": "paused"})
        assert await mgr.is_idle(inst) is False

    @pytest.mark.asyncio
    async def test_pending_review_is_idle(self):
        mgr, *_ = _make_manager()
        inst = Instance(
            kind="workspace", id="x", metadata={"job_status": "pending_review"}
        )
        assert await mgr.is_idle(inst) is True

    @pytest.mark.asyncio
    async def test_reviewing_job_without_live_child_is_idle(self):
        # With the durable live-child guard, 'reviewing' is back in the idle
        # set: a review-state parent with NO live critic sharing its pod is
        # quiescent and snapshot+free-able (the pre-bug optimization).
        mgr, *_ = _make_manager()
        inst = Instance(kind="workspace", id="x", metadata={"job_status": "reviewing"})
        assert await mgr.is_idle(inst) is True

    @pytest.mark.asyncio
    async def test_status_with_live_shared_child_is_not_idle(self):
        # The guard: an otherwise-idle parent (here 'paused') whose live pod is
        # shared by a non-terminal child (critic) must NOT be drained — doing so
        # kills the child's SSH. Keyed on the real dependency, not job status.
        mgr, *_ = _make_manager()
        inst = Instance(
            kind="workspace",
            id="x",
            metadata={"job_status": "paused", "has_live_shared_child": True},
        )
        assert await mgr.is_idle(inst) is False

    @pytest.mark.asyncio
    async def test_processing_is_not_idle(self):
        mgr, *_ = _make_manager()
        inst = Instance(kind="workspace", id="x", metadata={"job_status": "processing"})
        assert await mgr.is_idle(inst) is False

    @pytest.mark.asyncio
    async def test_ended_thread_is_idle(self):
        mgr, *_ = _make_manager()
        inst = Instance(kind="workspace", id="x", metadata={"thread_status": "ended"})
        assert await mgr.is_idle(inst) is True

    @pytest.mark.asyncio
    async def test_active_thread_is_not_idle(self):
        mgr, *_ = _make_manager()
        inst = Instance(kind="workspace", id="x", metadata={"thread_status": "active"})
        assert await mgr.is_idle(inst) is False

    @pytest.mark.asyncio
    async def test_no_status_is_not_idle(self):
        mgr, *_ = _make_manager()
        inst = Instance(kind="workspace", id="x", metadata={})
        assert await mgr.is_idle(inst) is False


class TestIsHealthy:
    @pytest.mark.asyncio
    async def test_running_pod_is_healthy(self):
        mgr, *_ = _make_manager()
        inst = Instance(kind="workspace", id="x", metadata={"pod_phase": "Running"})
        assert await mgr.is_healthy(inst) is True

    @pytest.mark.asyncio
    async def test_failed_pod_is_unhealthy(self):
        # Phase 2b will use this signal to trigger the crash detector.
        mgr, *_ = _make_manager()
        inst = Instance(kind="workspace", id="x", metadata={"pod_phase": "Failed"})
        assert await mgr.is_healthy(inst) is False


class TestCompletionFinalizerTeardownOwnership:
    """Gate-3 S36 and the generic lifecycle reaper must never act in parallel."""

    @pytest.mark.asyncio
    async def test_enabled_unhealthy_processing_job_keeps_non_idle_cleanup_authority(
        self,
    ):
        mgr, container, _, _, _ = _make_manager()
        instance = Instance(
            kind="workspace",
            id="workspace-failed-current",
            bound_to="failed-current",
            metadata={
                "job_status": "processing",
                "execution_lane": "stateless",
                "pod_phase": "Failed",
                "pod_uid": "11111111-1111-4111-8111-111111111111",
                "labels": {"srw/job-id": "failed-current"},
            },
        )
        mgr.list_instances = AsyncMock(return_value=[instance])
        mgr.reap_orphans = AsyncMock(return_value=0)
        result = await InstanceLifecycleReconciler([mgr]).tick()
        assert result["workspace"]["unhealthy"] == 1
        _assert_exact_workspace_delete(container, WorkspaceOwner.job("failed-current"))
        assert (
            container.prepare_workspace_cleanup_intent.await_args.kwargs.get(
                "require_idle_owner", False
            )
            is False
        )

    @pytest.mark.asyncio
    async def test_flag_off_preserves_terminal_reap_without_command_table_read(self):
        pod = _make_pod(
            "workspace-jdone",
            labels={"srw/job-id": "jdone"},
            phase="Failed",
        )
        mgr, _, _, _, db = _make_manager(
            pods=[pod],
            job_rows={"jdone": {"status": "completed", "context": {}}},
        )

        with patch(
            "orchestrator.services.lifecycle.workspace_manager.asyncio.to_thread",
            side_effect=_fake_to_thread,
        ):
            [inst] = await mgr.list_instances()

        assert "completion_finalization_owned" not in inst.metadata
        assert "completion_control_owned" not in inst.metadata
        assert "completion_lifecycle_disposition" not in inst.metadata
        assert "execution_lane" not in inst.metadata
        assert inst.metadata["pod_uid"] == "11111111-1111-4111-8111-111111111111"
        assert await mgr.is_healthy(inst) is False
        assert await mgr.is_reapable(inst) is True
        conn = db.acquire.return_value.__aenter__.return_value
        assert all(
            "job_completion_commands" not in str(call.args[0])
            for call in conn.fetchval.await_args_list
        )
        assert all(
            "_completion_control_claim" not in str(call.args[0])
            for call in conn.fetchval.await_args_list
        )

    @pytest.mark.asyncio
    async def test_unfinished_command_blocks_failed_pod_and_terminal_reap(self):
        pod = _make_pod(
            "workspace-jdone",
            labels={"srw/job-id": "jdone"},
            phase="Failed",
        )
        mgr, *_ = _make_manager(
            pods=[pod],
            job_rows={"jdone": {"status": "completed", "context": {}}},
            completion_commands_enabled=True,
            completion_command_exists=True,
        )

        with patch(
            "orchestrator.services.lifecycle.workspace_manager.asyncio.to_thread",
            side_effect=_fake_to_thread,
        ):
            [inst] = await mgr.list_instances()

        assert inst.metadata["completion_finalization_owned"] is True
        assert await mgr.is_healthy(inst) is True
        assert await mgr.is_idle(inst) is False
        assert await mgr.is_reapable(inst) is False

    @pytest.mark.asyncio
    async def test_done_or_absent_command_keeps_legacy_terminal_classification(self):
        pod = _make_pod(
            "workspace-jdone",
            labels={"srw/job-id": "jdone"},
            phase="Failed",
        )
        mgr, *_ = _make_manager(
            pods=[pod],
            job_rows={"jdone": {"status": "completed", "context": {}}},
            completion_commands_enabled=True,
            completion_command_exists=False,
        )

        with patch(
            "orchestrator.services.lifecycle.workspace_manager.asyncio.to_thread",
            side_effect=_fake_to_thread,
        ):
            [inst] = await mgr.list_instances()

        assert inst.metadata["completion_finalization_owned"] is False
        assert await mgr.is_healthy(inst) is False
        assert await mgr.is_reapable(inst) is True

    @pytest.mark.asyncio
    async def test_command_lookup_error_fails_closed_only_when_flag_on(self):
        pod = _make_pod("workspace-jdone", labels={"srw/job-id": "jdone"})
        mgr, _, _, _, db = _make_manager(
            pods=[pod],
            job_rows={"jdone": {"status": "completed", "context": {}}},
            completion_commands_enabled=True,
        )
        conn = db.acquire.return_value.__aenter__.return_value

        base_fetchrow = conn.fetchrow.side_effect

        async def _fetchrow(sql, *args):
            if "job_completion_sweep_exclusions" in sql:
                raise RuntimeError("completion relation unavailable")
            return await base_fetchrow(sql, *args)

        conn.fetchrow.side_effect = _fetchrow

        with patch(
            "orchestrator.services.lifecycle.workspace_manager.asyncio.to_thread",
            side_effect=_fake_to_thread,
        ):
            [inst] = await mgr.list_instances()

        assert inst.metadata["completion_lifecycle_disposition"] == "unknown"
        assert inst.metadata["completion_lifecycle_deferred"] is True
        assert await mgr.is_reapable(inst) is False

    @pytest.mark.asyncio
    async def test_action_time_recheck_blocks_snapshot_and_delete_after_list(self):
        pod = _make_pod("workspace-jdone", labels={"srw/job-id": "jdone"})
        job = {
            "status": "completed",
            "context": {"workspace_container": {"pod_ip": "10.0.0.7"}},
        }
        mgr, container, _, snapshot, db = _make_manager(
            pods=[pod],
            job_rows={"jdone": job},
            completion_commands_enabled=True,
        )
        command = {"route": None}
        conn = db.acquire.return_value.__aenter__.return_value
        base_fetchrow = conn.fetchrow.side_effect

        async def _fetchrow(sql, *args):
            if "job_completion_sweep_exclusions" in sql and command["route"]:
                return {
                    "command_id": "44444444-4444-4444-8444-444444444444",
                    "route": command["route"],
                }
            return await base_fetchrow(sql, *args)

        conn.fetchrow.side_effect = _fetchrow

        with patch(
            "orchestrator.services.lifecycle.workspace_manager.asyncio.to_thread",
            side_effect=_fake_to_thread,
        ):
            [inst] = await mgr.list_instances()
        assert inst.metadata["completion_finalization_owned"] is False

        command["route"] = "resume_finalizer"
        assert await mgr.snapshot(inst) is None
        await mgr.delete(inst, grace_s=0)
        container.create_workspace = AsyncMock(return_value=True)
        give_up_inst = Instance(
            kind="workspace",
            id="workspace-jdone",
            bound_to="jdone",
            metadata={
                "labels": {"srw/job-id": "jdone"},
                "job_status": "paused",
                "volume_ephemeral": False,
            },
        )
        await mgr.give_up(give_up_inst, grace_s=0)

        snapshot.capture_vm_snapshot.assert_not_awaited()
        container.delete_workspace_with_outcome.assert_not_awaited()
        container.create_workspace.assert_not_awaited()
        route_queries = [
            str(call.args[0])
            for call in conn.fetchrow.await_args_list
            if "job_completion_sweep_exclusions" in str(call.args[0])
        ]
        # list + snapshot + delete. give_up's fixture has no jobs row and is
        # therefore a command-ineligible legacy orphan without a route read.
        assert len(route_queries) == 3
        assert mgr._test_completion_router.enqueue_job.await_count == 2


class TestCompletionControlLifecycleOwnership:
    """A claimed human control and the generic reaper never share a resource."""

    @pytest.mark.asyncio
    async def test_processing_job_reap_does_not_acquire_a_control_claim(
        self, monkeypatch
    ):
        """A busy workspace must not acquire teardown authority or block recovery."""

        monkeypatch.delenv("WORKSPACE_IMAGE", raising=False)
        pod = _make_pod(
            "workspace-j1",
            labels={"srw/job-id": "j1", "srw.io/component": "agent-workspace"},
        )
        mgr, container, _, snapshot, db = _make_manager(
            pods=[pod],
            job_rows={
                "j1": {
                    "status": "processing",
                    "execution_lane": "pinned",
                    "context": {
                        "workspace_container": {
                            "status": "ready",
                            "pod_ip": "10.0.0.7",
                        }
                    },
                }
            },
            completion_commands_enabled=True,
        )
        listed = MagicMock()
        listed.items = []
        container._core_api.list_namespaced_persistent_volume_claim.return_value = (
            listed
        )

        with patch(
            "orchestrator.services.lifecycle.workspace_manager.asyncio.to_thread",
            side_effect=_fake_to_thread,
        ):
            report = await InstanceLifecycleReconciler([mgr]).tick()

        assert report["workspace"]["reaped"] == 0
        snapshot.capture_vm_snapshot.assert_not_awaited()
        container.delete_workspace_with_outcome.assert_not_awaited()
        conn = db.acquire.return_value.__aenter__.return_value
        assert not any(
            "UPDATE jobs" in str(call.args[0])
            and "_completion_control_claim" in str(call.args[0])
            for call in conn.fetchrow.await_args_list
        )

    @pytest.mark.asyncio
    async def test_live_or_malformed_marker_preserves_failed_terminal_workspace(self):
        pod = _make_pod(
            "workspace-jdone",
            labels={"srw/job-id": "jdone"},
            phase="Failed",
        )
        mgr, _, _, _, db = _make_manager(
            pods=[pod],
            job_rows={
                "jdone": {
                    "status": "completed",
                    "context": {"_completion_control_claim": []},
                }
            },
            completion_commands_enabled=True,
            completion_control_active=True,
        )

        with patch(
            "orchestrator.services.lifecycle.workspace_manager.asyncio.to_thread",
            side_effect=_fake_to_thread,
        ):
            [inst] = await mgr.list_instances()

        assert inst.metadata["completion_control_owned"] is True
        assert await mgr.is_healthy(inst) is True
        assert await mgr.is_idle(inst) is False
        assert await mgr.is_reapable(inst) is False
        conn = db.acquire.return_value.__aenter__.return_value
        [sql] = [
            str(call.args[0])
            for call in conn.fetchrow.await_args_list
            if "FROM jobs" in str(call.args[0]) and "FOR UPDATE" in str(call.args[0])
        ]
        assert "jsonb_typeof" in sql
        assert "clock_timestamp()" in sql
        assert "expires_epoch" in sql

    @pytest.mark.asyncio
    async def test_action_time_recheck_blocks_snapshot_delete_and_give_up(self):
        mgr, container, _, snapshot, db = _make_manager(
            job_rows={"j1": {"status": "paused", "context": {}}},
            completion_commands_enabled=True,
            completion_control_active=True,
        )
        container.create_workspace = AsyncMock(return_value=True)
        inst = Instance(
            kind="workspace",
            id="workspace-j1",
            bound_to="j1",
            metadata={
                "labels": {"srw/job-id": "j1"},
                "job_status": "paused",
                "pod_ip": "10.0.0.7",
                "volume_ephemeral": False,
            },
        )

        assert await mgr.snapshot(inst) is None
        await mgr.delete(inst, grace_s=0)
        await mgr.give_up(inst, grace_s=0)

        snapshot.capture_vm_snapshot.assert_not_awaited()
        container.delete_workspace_with_outcome.assert_not_awaited()
        container.create_workspace.assert_not_awaited()
        conn = db.acquire.return_value.__aenter__.return_value
        marker_queries = [
            call
            for call in conn.fetchrow.await_args_list
            if "FROM jobs" in str(call.args[0]) and "FOR UPDATE" in str(call.args[0])
        ]
        assert len(marker_queries) == 3

    @pytest.mark.asyncio
    async def test_marker_lookup_error_fails_closed(self):
        pod = _make_pod("workspace-jdone", labels={"srw/job-id": "jdone"})
        mgr, _, _, _, db = _make_manager(
            pods=[pod],
            job_rows={"jdone": {"status": "completed", "context": {}}},
            completion_commands_enabled=True,
        )
        conn = db.acquire.return_value.__aenter__.return_value

        base_fetchrow = conn.fetchrow.side_effect

        async def _fetchrow(sql, *args):
            if "FROM jobs" in sql and "FOR UPDATE" in sql:
                raise RuntimeError("control lookup unavailable")
            return await base_fetchrow(sql, *args)

        conn.fetchrow.side_effect = _fetchrow
        with patch(
            "orchestrator.services.lifecycle.workspace_manager.asyncio.to_thread",
            side_effect=_fake_to_thread,
        ):
            [inst] = await mgr.list_instances()

        assert inst.metadata["completion_lifecycle_disposition"] == "unknown"
        assert await mgr.is_reapable(inst) is False

    @pytest.mark.asyncio
    async def test_dirty_flip_requires_terminal_snapshot_attestation(self, monkeypatch):
        monkeypatch.delenv("WORKSPACE_IMAGE", raising=False)
        pod = _make_pod("workspace-j1", labels={"srw/job-id": "j1"})
        mgr, container, _, snapshot, db = _make_manager(
            pods=[pod],
            job_rows={
                "j1": {
                    "status": "completed",
                    "execution_lane": "pinned",
                    "context": {"workspace_container": {"pod_ip": "10.0.0.7"}},
                }
            },
            completion_commands_enabled=True,
        )
        mgr.is_dirty = AsyncMock(side_effect=[False, True])
        mgr.is_reachable = AsyncMock(return_value=True)
        mgr.reap_orphans = AsyncMock(return_value=0)

        report = await InstanceLifecycleReconciler([mgr]).tick()

        assert report["workspace"]["reaped"] == 0
        snapshot.capture_vm_snapshot.assert_not_awaited()
        container.delete_workspace_with_outcome.assert_not_awaited()
        db.merge_workspace_container_context.assert_not_awaited()
        container.capture_terminal_workspace_identity.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_captured_delete_waits_for_exact_absence_before_follow_on(self):
        mgr, container, _, _, _ = _make_manager(
            job_rows={
                "j1": {
                    "status": "completed",
                    "execution_lane": "pinned",
                    "context": {},
                }
            },
            completion_commands_enabled=True,
        )
        container.reconcile_workspace_cleanup_intent.return_value = (
            WorkspaceCleanupOutcome("retryable", 7)
        )
        inst = Instance(
            kind="workspace",
            id="workspace-j1",
            bound_to="j1",
            metadata={
                "labels": {"srw/job-id": "j1"},
                "job_status": "completed",
                "execution_lane": "pinned",
                "pod_uid": "11111111-1111-4111-8111-111111111111",
                "volume_ephemeral": False,
            },
        )

        await mgr.delete(inst, grace_s=0)

        _assert_exact_workspace_delete(container, WorkspaceOwner.job("j1"))
        container.delete_workspace_pvc.assert_not_awaited()
        container._delete_service.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_lost_term_after_exact_delete_has_no_pvc_or_service_follow_on(self):
        mgr, container, _, _, db = _make_manager(
            job_rows={
                "j1": {
                    "status": "completed",
                    "execution_lane": "pinned",
                    "context": {},
                }
            },
            completion_commands_enabled=True,
        )
        calls = 0

        async def _refresh(permit):
            nonlocal calls
            calls += 1
            if calls >= 3:
                permit.lost.set()
                return False
            return True

        mgr._completion_lifecycle.refresh = AsyncMock(side_effect=_refresh)
        inst = Instance(
            kind="workspace",
            id="workspace-j1",
            bound_to="j1",
            metadata={
                "labels": {"srw/job-id": "j1"},
                "job_status": "completed",
                "execution_lane": "pinned",
                "pod_uid": "11111111-1111-4111-8111-111111111111",
                "volume_ephemeral": False,
            },
        )

        await mgr.delete(inst, grace_s=0)

        container.prepare_workspace_cleanup_intent.assert_awaited_once()
        container.reconcile_workspace_cleanup_intent.assert_not_awaited()
        container.delete_workspace_pvc.assert_not_awaited()
        container._delete_service.assert_not_awaited()
        conn = db.acquire.return_value.__aenter__.return_value
        assert not any(
            "- '_completion_control_claim'" in str(call.args[0])
            for call in conn.fetchrow.await_args_list
        )

    @pytest.mark.asyncio
    @pytest.mark.parametrize("failed_resource", ["pvc", "service"])
    async def test_ambiguous_residual_delete_retains_lifecycle_claim(
        self, failed_resource
    ):
        mgr, container, _, _, db = _make_manager(
            job_rows={
                "j1": {
                    "status": "completed",
                    "execution_lane": "pinned",
                    "context": {},
                }
            },
            completion_commands_enabled=True,
        )
        container.reconcile_workspace_cleanup_intent.return_value = (
            WorkspaceCleanupOutcome("retryable", 7)
        )
        inst = Instance(
            kind="workspace",
            id="workspace-j1",
            bound_to="j1",
            metadata={
                "labels": {"srw/job-id": "j1"},
                "job_status": "completed",
                "execution_lane": "pinned",
                "pod_uid": "11111111-1111-4111-8111-111111111111",
                "volume_ephemeral": False,
            },
        )

        await mgr.delete(inst, grace_s=0)

        _assert_exact_workspace_delete(container, WorkspaceOwner.job("j1"))
        assert (
            container.prepare_workspace_cleanup_intent.await_args.kwargs[
                "reclaim_shared_resources"
            ]
            is True
        )
        container.delete_workspace_pvc.assert_not_awaited()
        container._delete_service.assert_not_awaited()
        conn = db.acquire.return_value.__aenter__.return_value
        assert not any(
            "- '_completion_control_claim'" in str(call.args[0])
            for call in conn.fetchrow.await_args_list
        )

    @pytest.mark.asyncio
    async def test_captured_absent_residuals_are_not_name_deleted(self):
        mgr, container, _, _, db = _make_manager(
            job_rows={
                "j1": {
                    "status": "completed",
                    "execution_lane": "pinned",
                    "context": {},
                }
            },
            completion_commands_enabled=True,
        )
        container.capture_workspace_teardown_identity.return_value = (
            WorkspaceTeardownIdentity(
                pod_uid="11111111-1111-4111-8111-111111111111",
                pvc_uid=None,
                service_uid=None,
            )
        )
        inst = Instance(
            kind="workspace",
            id="workspace-j1",
            bound_to="j1",
            metadata={
                "labels": {"srw/job-id": "j1"},
                "job_status": "completed",
                "execution_lane": "pinned",
                "pod_uid": "11111111-1111-4111-8111-111111111111",
                "volume_ephemeral": False,
            },
        )

        await mgr.delete(inst, grace_s=0)

        _assert_exact_workspace_delete(container, WorkspaceOwner.job("j1"))
        container.delete_workspace_pvc.assert_not_awaited()
        container._delete_service.assert_not_awaited()
        conn = db.acquire.return_value.__aenter__.return_value
        assert any(
            "- '_completion_control_claim'" in str(call.args[0])
            for call in conn.fetchrow.await_args_list
        )


# =============================================================================
# is_reapable (teardown eligibility — superset of is_idle)
# =============================================================================


class TestIsReapable:
    @pytest.mark.asyncio
    async def test_completed_job_is_reapable(self):
        mgr, *_ = _make_manager()
        inst = Instance(kind="workspace", id="x", metadata={"job_status": "completed"})
        assert await mgr.is_reapable(inst) is True

    @pytest.mark.asyncio
    async def test_failed_job_is_reapable(self):
        mgr, *_ = _make_manager()
        inst = Instance(kind="workspace", id="x", metadata={"job_status": "failed"})
        assert await mgr.is_reapable(inst) is True

    @pytest.mark.asyncio
    async def test_paused_job_is_reapable_after_grace(self):
        mgr, *_ = _make_manager()
        inst = Instance(
            kind="workspace",
            id="x",
            metadata={
                "job_status": "paused",
                "job_updated_at": datetime.now(timezone.utc) - timedelta(hours=2),
            },
        )
        assert await mgr.is_reapable(inst) is True

    @pytest.mark.asyncio
    async def test_freshly_paused_job_is_not_reapable(self):
        # The incident shape: a job pauses on a vm_upgrade approval (24h TTL)
        # and the reaper destroyed the workspace on the next tick. Within the
        # warm grace the pod must survive.
        mgr, *_ = _make_manager()
        inst = Instance(
            kind="workspace",
            id="x",
            metadata={
                "job_status": "paused",
                "job_updated_at": datetime.now(timezone.utc),
            },
        )
        assert await mgr.is_reapable(inst) is False

    @pytest.mark.asyncio
    async def test_paused_grace_env_override(self, monkeypatch):
        # WORKSPACE_PAUSED_REAP_GRACE_S=0 disables the grace (old behavior).
        monkeypatch.setenv("WORKSPACE_PAUSED_REAP_GRACE_S", "0")
        mgr, *_ = _make_manager()
        inst = Instance(
            kind="workspace",
            id="x",
            metadata={
                "job_status": "paused",
                "job_updated_at": datetime.now(timezone.utc),
            },
        )
        assert await mgr.is_reapable(inst) is True

    @pytest.mark.asyncio
    async def test_reviewing_job_without_live_child_is_reapable(self):
        # Durable guard restores 'reviewing' to the reapable set: once no live
        # critic shares the pod (critic terminated), the review-state parent's
        # pod can be snapshot+freed like 'pending_review'.
        mgr, *_ = _make_manager()
        inst = Instance(kind="workspace", id="x", metadata={"job_status": "reviewing"})
        assert await mgr.is_reapable(inst) is True

    @pytest.mark.asyncio
    async def test_status_with_live_shared_child_is_not_reapable(self):
        # Regression (the P0 bug): a parent whose live pod is shared by a
        # non-terminal critic must NOT be reaped, whatever its own status.
        # Reaping (snapshot→delete) strands the headless Service → the critic's
        # next SSH is NXDOMAIN → the whole review fails. Keyed on the live child,
        # not on job_status. See knowledge-base/knowledge/issues/reviewing_parent_pod_reaped_under_critic.md.
        mgr, *_ = _make_manager()
        for status in ("reviewing", "pending_review", "paused"):
            inst = Instance(
                kind="workspace",
                id="x",
                metadata={"job_status": status, "has_live_shared_child": True},
            )
            assert await mgr.is_reapable(inst) is False, status

    @pytest.mark.asyncio
    async def test_processing_job_not_reapable(self):
        mgr, *_ = _make_manager()
        inst = Instance(kind="workspace", id="x", metadata={"job_status": "processing"})
        assert await mgr.is_reapable(inst) is False

    @pytest.mark.asyncio
    async def test_ended_thread_is_reapable(self):
        mgr, *_ = _make_manager()
        inst = Instance(kind="workspace", id="x", metadata={"thread_status": "ended"})
        assert await mgr.is_reapable(inst) is True

    @pytest.mark.asyncio
    async def test_active_thread_not_reapable(self):
        mgr, *_ = _make_manager()
        inst = Instance(kind="workspace", id="x", metadata={"thread_status": "active"})
        assert await mgr.is_reapable(inst) is False

    @pytest.mark.asyncio
    async def test_no_status_not_reapable(self):
        mgr, *_ = _make_manager()
        inst = Instance(kind="workspace", id="x", metadata={})
        assert await mgr.is_reapable(inst) is False


# =============================================================================
# Idle Pod release: an idle job's Pod goes, its PVC keeps the work
# =============================================================================


def _idle_job_metadata(**overrides) -> dict:
    metadata = {
        "labels": {"srw/job-id": "j1"},
        "job_status": "pending_review",
        "job_updated_at": datetime.now(timezone.utc) - timedelta(hours=2),
        "job_assigned_agent": False,
        "ide_status": None,
        "pod_ip": "10.0.0.7",
        "pod_uid": "11111111-1111-4111-8111-111111111111",
        "volume_ephemeral": False,
    }
    metadata.update(overrides)
    return metadata


def _pvc_backed_pod(name: str, labels: dict):
    pod = _make_pod(name, labels=labels)
    volume = MagicMock()
    volume.name = "workspace-data"
    volume.persistent_volume_claim = MagicMock()
    pod.spec.volumes = [volume]
    return pod


class TestIdlePodRelease:
    @pytest.fixture(autouse=True)
    def _release_after_an_hour(self, monkeypatch):
        monkeypatch.setenv("WORKSPACE_IDLE_POD_RELEASE_SECONDS", "3600")

    def _inst(self, **overrides) -> Instance:
        return Instance(
            kind="workspace",
            id="workspace-j1",
            bound_to="j1",
            metadata=_idle_job_metadata(**overrides),
        )

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "status", ["pending_review", "waiting_for_reply", "paused"]
    )
    async def test_idle_pvc_job_is_reapable_and_clean(self, status):
        mgr, *_ = _make_manager()
        inst = self._inst(job_status=status)
        assert await mgr.is_reapable(inst) is True
        assert await mgr.is_dirty(inst) is False

    @pytest.mark.asyncio
    @pytest.mark.parametrize("value", [None, "0", "-5", "soon"])
    async def test_release_off_keeps_capture_containment(self, monkeypatch, value):
        if value is None:
            monkeypatch.delenv("WORKSPACE_IDLE_POD_RELEASE_SECONDS")
        else:
            monkeypatch.setenv("WORKSPACE_IDLE_POD_RELEASE_SECONDS", value)
        mgr, *_ = _make_manager()
        inst = self._inst()
        assert await mgr.is_reapable(inst) is False
        assert await mgr.is_dirty(inst) is True

    @pytest.mark.asyncio
    async def test_recently_changed_job_keeps_its_pod(self):
        mgr, *_ = _make_manager()
        inst = self._inst(
            job_updated_at=datetime.now(timezone.utc) - timedelta(minutes=10)
        )
        assert await mgr.is_reapable(inst) is False

    @pytest.mark.asyncio
    async def test_unknown_idle_age_keeps_its_pod(self):
        mgr, *_ = _make_manager()
        assert await mgr.is_reapable(self._inst(job_updated_at=None)) is False

    @pytest.mark.asyncio
    @pytest.mark.parametrize("assigned", [True, None])
    async def test_assigned_or_unknown_agent_keeps_its_pod(self, assigned):
        # A parked pinned agent still drives the workspace; phase approval
        # resumes it in-process without re-checking the Pod.
        mgr, *_ = _make_manager()
        assert await mgr.is_reapable(self._inst(job_assigned_agent=assigned)) is False

    @pytest.mark.asyncio
    async def test_emptydir_workspace_keeps_its_pod(self):
        mgr, *_ = _make_manager()
        assert await mgr.is_reapable(self._inst(volume_ephemeral=True)) is False

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "ide_status", ["active", "ready", "restoring", "cleanup_pending", "new"]
    )
    async def test_live_ide_keeps_its_pod(self, ide_status):
        mgr, *_ = _make_manager()
        assert await mgr.is_reapable(self._inst(ide_status=ide_status)) is False

    @pytest.mark.asyncio
    @pytest.mark.parametrize("ide_status", ["expired", "failed", "stopped"])
    async def test_finished_ide_allows_release(self, ide_status):
        mgr, *_ = _make_manager()
        assert await mgr.is_reapable(self._inst(ide_status=ide_status)) is True

    @pytest.mark.asyncio
    async def test_reviewing_parent_stays_contained(self):
        mgr, *_ = _make_manager()
        inst = self._inst(job_status="reviewing")
        assert await mgr.is_reapable(inst) is False

    @pytest.mark.asyncio
    async def test_live_shared_child_still_wins(self):
        mgr, *_ = _make_manager()
        assert await mgr.is_reapable(self._inst(has_live_shared_child=True)) is False

    @pytest.mark.asyncio
    async def test_terminal_job_without_snapshot_stays_contained(self):
        mgr, *_ = _make_manager()
        inst = self._inst(job_status="completed")
        assert await mgr.is_reapable(inst) is False
        assert await mgr.is_dirty(inst) is True

    @pytest.mark.asyncio
    async def test_dirty_thread_stays_contained(self):
        mgr, *_ = _make_manager()
        inst = Instance(
            kind="workspace",
            id="ws-thread-t1",
            bound_to="t1",
            metadata={
                "labels": {"srw/thread-id": "t1"},
                "thread_status": "ended",
                "total_turns": 3,
                "pod_ip": "10.0.0.8",
                "pod_uid": "11111111-1111-4111-8111-111111111111",
                "volume_ephemeral": False,
            },
        )
        assert await mgr.is_reapable(inst) is False

    @pytest.mark.asyncio
    async def test_list_instances_reports_agent_and_ide(self):
        mgr, *_ = _make_manager(
            pods=[
                _pvc_backed_pod("workspace-j1", labels={"srw/job-id": "j1"}),
                _pvc_backed_pod("workspace-j2", labels={"srw/job-id": "j2"}),
            ],
            job_rows={
                "j1": {
                    "status": "pending_review",
                    "assigned_agent_id": None,
                    "context": {"ide_session": {"status": "active"}},
                },
                "j2": {
                    "status": "pending_review",
                    "assigned_agent_id": "agent-1",
                    "context": {"ide_session": "malformed"},
                },
            },
        )
        with patch(
            "orchestrator.services.lifecycle.workspace_manager.asyncio.to_thread",
            side_effect=_fake_to_thread,
        ):
            instances = {i.bound_to: i for i in await mgr.list_instances()}

        assert instances["j1"].metadata["job_assigned_agent"] is False
        assert instances["j1"].metadata["ide_status"] == "active"
        assert instances["j1"].metadata["volume_ephemeral"] is False
        assert instances["j2"].metadata["job_assigned_agent"] is True
        assert instances["j2"].metadata["ide_status"] is None

    @pytest.mark.asyncio
    async def test_tick_releases_the_pod_and_keeps_the_pvc(self, monkeypatch):
        monkeypatch.delenv("WORKSPACE_IMAGE", raising=False)
        pod = _pvc_backed_pod("workspace-j1", labels={"srw/job-id": "j1"})
        mgr, container, suspension, snapshot, db = _make_manager(
            pods=[pod],
            job_rows={
                "j1": {
                    "status": "pending_review",
                    "assigned_agent_id": None,
                    "updated_at": datetime.now(timezone.utc) - timedelta(hours=2),
                    "context": {
                        "workspace_container": {
                            "status": "ready",
                            "pod_ip": "10.0.0.7",
                        }
                    },
                }
            },
        )
        mgr.reap_orphans = AsyncMock(return_value=0)
        mgr._tcp_probe = AsyncMock(return_value=True)

        with patch(
            "orchestrator.services.lifecycle.workspace_manager.asyncio.to_thread",
            side_effect=_fake_to_thread,
        ):
            report = await InstanceLifecycleReconciler([mgr]).tick()

        assert report["workspace"]["reaped"] == 1
        assert report["workspace"]["reap_attempts"] == 0
        assert report["workspace"]["reap_forced"] == 0
        _assert_exact_workspace_delete(container, WorkspaceOwner.job("j1"))
        prepare = container.prepare_workspace_cleanup_intent.await_args
        assert prepare.kwargs["target_disposition"] == "deleted"
        assert prepare.kwargs["reclaim_shared_resources"] is False
        assert prepare.kwargs["admission_source"] == "automatic"
        assert prepare.kwargs.get("require_idle_owner", False) is True
        container.delete_workspace_pvc.assert_not_awaited()
        container.attest_workspace_runtime.assert_not_awaited()
        snapshot.capture_vm_snapshot.assert_not_awaited()
        db.merge_workspace_container_context.assert_not_awaited()


def _idle_job_row(**overrides) -> dict:
    """The row of a job that changed last two hours ago, on a ready Pod."""
    return {
        "status": "pending_review",
        "assigned_agent_id": None,
        "freeze_data": None,
        "updated_at": datetime.now(timezone.utc) - timedelta(hours=2),
        "context": {
            "workspace_container": {
                "provisioner": "k8s",
                "status": "ready",
                "pod_ip": "10.0.0.7",
                "_runtime_incarnation": "11111111-1111-4111-8111-111111111111",
            },
            "_workspace_binding": {
                "kind": "remote",
                "generation": "22222222-2222-4222-8222-222222222222",
            },
        },
        **overrides,
    }


def _with_workspace(row: dict, **fields) -> dict:
    """The row with fields of its workspace record changed."""
    context = row["context"]
    workspace = {**context["workspace_container"], **fields}
    return {**row, "context": {**context, "workspace_container": workspace}}


def _with_binding(row: dict, binding: dict | None) -> dict:
    """The row with another workspace binding, or with none."""
    context = {k: v for k, v in row["context"].items() if k != "_workspace_binding"}
    if binding is not None:
        context["_workspace_binding"] = binding
    return {**row, "context": context}


def _paused_by_a_person(row: dict) -> dict:
    pause = {"version": 1, "source": "public_pause", "hold_id": "h1"}
    context = {**row["context"], "_operator_pause_hold": pause}
    return {**row, "status": "paused", "context": context}


async def _listed_job(row: dict, *, service, volume: bool = True, **kwargs):
    """A manager with ``service`` and the job's workspace as it lists it."""
    make_pod = _pvc_backed_pod if volume else _make_pod
    job_id = _job_id(1)
    _, container, suspension, snapshot, db = _make_manager(
        pods=[make_pod("workspace-j1", labels={"srw/job-id": job_id})],
        job_rows={job_id: row},
    )
    mgr = WorkspaceInstanceManager(
        container_provisioner=container,
        suspension_service=suspension,
        snapshot_service=snapshot,
        db=db,
        idle_release=service,
        **kwargs,
    )
    with patch(
        "orchestrator.services.lifecycle.workspace_manager.asyncio.to_thread",
        side_effect=_fake_to_thread,
    ):
        (inst,) = await mgr.list_instances()
    return mgr, inst


class TestTheTimerAndTheIdleRelease:
    """The 24-hour timer and the idle release never both take a Pod."""

    @pytest.fixture(autouse=True)
    def _settings(self, monkeypatch):
        monkeypatch.setenv("CONTAINER_IDLE_RELEASE_ENABLED", "true")
        monkeypatch.setenv("WORKSPACE_IDLE_POD_RELEASE_SECONDS", "3600")
        monkeypatch.delenv("WORKSPACE_PAUSED_REAP_GRACE_S", raising=False)

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "row",
        [
            _idle_job_row(),
            _idle_job_row(status="waiting_for_reply"),
            _paused_by_a_person(_idle_job_row()),
        ],
        ids=["review", "reply", "public_pause"],
    )
    async def test_the_timer_stands_down_for_a_waiting_volume_job_with_the_switch_on(
        self, row
    ):
        mgr, inst = await _listed_job(row, service=_release_service())
        assert inst.metadata["wait_kind"] is not None
        assert inst.metadata["volume_ephemeral"] is False
        assert await mgr.is_reapable(inst) is False
        with patch(
            TestIdleReleaseQueue._PREFILTER,
            AsyncMock(side_effect=lambda _db, *, job_ids, **_: job_ids),
        ):
            inst.metadata["pod_phase"] = "Running"
            assert await mgr.queue_idle_releases([inst]) == 1

        # Without the release service it is the timer's, as before.
        without, inst = await _listed_job(row, service=None)
        assert await without.is_reapable(inst) is True

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "row",
        [
            _with_binding(_idle_job_row(), None),
            _with_binding(_idle_job_row(), {"kind": "remote"}),
            _with_workspace(_idle_job_row(), status="failed"),
            # Its clock times the VM, not the container it ran in before.
            _idle_job_row(config_override={"workspace": {"backend": "vm"}}),
        ],
        ids=["no_binding", "no_generation", "failed", "in_a_vm"],
    )
    async def test_the_timer_keeps_a_waiting_volume_job_the_release_cannot_take(
        self, row, caplog
    ):
        service = _release_service()
        mgr, inst = await _listed_job(row, service=service)
        assert inst.metadata["wait_kind"] is not None
        without, bare = await _listed_job(row, service=None)
        assert await without.is_reapable(bare) is True
        assert await mgr.is_reapable(inst) is True

        # Said once per Pod, and not while the wait may still be short.
        caplog.set_level(logging.WARNING, logger=TestIdleReleaseQueue._LOGGER)
        inst.metadata["pod_phase"] = "Running"
        inst.metadata["pod_age_s"] = 60.0
        assert await mgr.queue_idle_releases([inst]) == 0
        assert caplog.records == []
        inst.metadata["pod_age_s"] = 7200.0
        for uid in ("pod-1", "pod-1", "pod-2"):
            inst.metadata["pod_uid"] = uid
            assert await mgr.queue_idle_releases([inst]) == 0
        service.submit.assert_not_called()
        assert [r.getMessage() for r in caplog.records] == [
            f"Idle release: job {inst.bound_to} waits with workspace Pod workspace-j1 "
            "that the release cannot take (its record names no ready Pod with a "
            "workspace binding, or the job runs in a VM); only the timer "
            "WORKSPACE_IDLE_POD_RELEASE_SECONDS does"
        ] * 2

    @pytest.mark.asyncio
    async def test_a_release_in_flight_on_a_volume_stays_the_releases(self, caplog):
        """The Pod is being deleted, so the record names no ready Pod: the
        release is still the one that finishes this, not the timer."""
        row = _with_workspace(_idle_job_row(), status="retiring_process_zero")
        row["context"]["idle_release"] = {
            "release_id": "33333333-3333-4333-8333-333333333333",
            "episode_id": "44444444-4444-4444-8444-444444444444",
            "episode_revision": 1,
            "runtime_incarnation": "11111111-1111-4111-8111-111111111111",
            "workspace_generation": "22222222-2222-4222-8222-222222222222",
            "ssh_host_key_fingerprint": "SHA256:host",
            "wait_status": "pending_review",
            "phase": "settling",
            "recorded_at": "2026-12-24T08:00:00+00:00",
            "pvc_uid": "55555555-5555-4555-8555-555555555555",
        }
        service = _release_service()
        mgr, inst = await _listed_job(row, service=service)
        assert await mgr.is_reapable(inst) is False
        inst.metadata.update(pod_phase="Running", pod_age_s=7200.0)
        caplog.set_level(logging.WARNING, logger=TestIdleReleaseQueue._LOGGER)
        with patch(
            TestIdleReleaseQueue._PREFILTER,
            AsyncMock(side_effect=lambda _db, *, job_ids, **_: job_ids),
        ):
            assert await mgr.queue_idle_releases([inst]) == 1
        assert caplog.records == []

    @pytest.mark.asyncio
    async def test_the_timer_stays_for_a_job_paused_for_capacity(self):
        # Paused with what stopped it in its freeze: nobody is asked, so the
        # release never takes it.
        row = _idle_job_row(status="paused", freeze_data={"freeze_type": "quota"})
        service = _release_service()
        mgr, inst = await _listed_job(row, service=service)
        assert inst.metadata["wait_kind"] is None
        assert await mgr.is_reapable(inst) is True
        inst.metadata["pod_phase"] = "Running"
        assert await mgr.queue_idle_releases([inst]) == 0
        service.submit.assert_not_called()

    @pytest.mark.asyncio
    @pytest.mark.parametrize("service", [True, False], ids=["service", "no-service"])
    @pytest.mark.parametrize("volume", [True, False], ids=["volume", "no-volume"])
    async def test_the_timer_is_unchanged_with_the_switch_off(
        self, monkeypatch, service, volume
    ):
        monkeypatch.delenv("CONTAINER_IDLE_RELEASE_ENABLED")
        rows = {
            "review": _idle_job_row(),
            "reply": _idle_job_row(status="waiting_for_reply"),
            "public_pause": _paused_by_a_person(_idle_job_row()),
            "frozen": _idle_job_row(status="paused", freeze_data={"freeze_type": "x"}),
            "fresh": _idle_job_row(updated_at=datetime.now(timezone.utc)),
            "assigned": _idle_job_row(assigned_agent_id="agent-1"),
            "reviewing": _idle_job_row(status="reviewing"),
            "processing": _idle_job_row(status="processing"),
        }
        answers = {}
        for name, row in rows.items():
            mgr, inst = await _listed_job(
                row, service=_release_service() if service else None, volume=volume
            )
            answers[name] = await mgr.is_reapable(inst)
            assert await mgr.queue_idle_releases([inst]) == 0
        taken = {"review", "reply", "public_pause", "frozen"} if volume else set()
        assert {name for name, answer in answers.items() if answer} == taken

    @pytest.mark.asyncio
    @pytest.mark.parametrize("switch", ["true", "false"])
    async def test_the_reaper_claims_no_job_the_idle_check_refuses(
        self, monkeypatch, switch
    ):
        """Paused, without a freeze and without a person's Pause: the
        dispatcher picks it up again. The database refused its cleanup, but
        only after a claim that held off a Resume and a Cancel."""
        monkeypatch.setenv("CONTAINER_IDLE_RELEASE_ENABLED", switch)
        mgr, inst = await _listed_job(
            _idle_job_row(status="paused"),
            service=_release_service(),
            # Only with completion commands is there a claim to take.
            completion_commands_enabled=True,
            completion_router=AsyncMock(),
        )
        claims = []

        @asynccontextmanager
        async def lifecycle_action(inst, *, source):
            claims.append((inst.id, source))
            yield MagicMock(local=False)

        monkeypatch.setattr(mgr, "lifecycle_action", lifecycle_action)
        monkeypatch.setattr(mgr, "list_instances", AsyncMock(return_value=[inst]))
        mgr.reap_orphans = AsyncMock(return_value=0)
        monkeypatch.delenv("WORKSPACE_IMAGE", raising=False)
        await InstanceLifecycleReconciler([mgr]).tick()
        assert claims == []
        assert await mgr.is_reapable(inst) is False

    @pytest.mark.asyncio
    async def test_an_ended_job_is_still_reaped(self):
        row = _idle_job_row(status="completed", assigned_agent_id="agent-1")
        row["context"]["snapshot"] = {"status": "available"}
        mgr, inst = await _listed_job(row, service=_release_service(), volume=False)
        assert await mgr.is_reapable(inst) is True


# =============================================================================
# Missing-row orphan reap (job deleted while its pod lived)
# =============================================================================


class TestMissingRowOrphan:
    """A pod whose bound row is confirmed gone (job/thread deleted) is an
    orphan: reapable once past the grace age, clean (nothing to snapshot),
    terminal (PVC/Service reclaimed). A *failed* lookup must never be
    mistaken for a missing row. See
    knowledge-history/done/deleted_job_orphans_workspace_pod.md."""

    @staticmethod
    def _orphan_pod(job_id: str = "jgone", age_hours: float = 2.0):
        pod = _make_pod(
            f"workspace-{job_id}",
            labels={"srw/job-id": job_id, "srw.io/component": "agent-workspace"},
        )
        pod.metadata.creation_timestamp = datetime.now(timezone.utc) - timedelta(
            hours=age_hours
        )
        return pod

    @pytest.mark.asyncio
    async def test_list_instances_marks_missing_job_row(self):
        mgr, *_ = _make_manager(pods=[self._orphan_pod()])  # no job_rows → row gone
        with patch(
            "orchestrator.services.lifecycle.workspace_manager.asyncio.to_thread",
            side_effect=_fake_to_thread,
        ):
            (inst,) = await mgr.list_instances()
        assert inst.metadata["bound_row_missing"] is True
        assert inst.metadata["pod_age_s"] == pytest.approx(7200, abs=60)

    @pytest.mark.asyncio
    async def test_list_instances_marks_missing_thread_row(self):
        pod = _make_pod(
            "ws-thread-gone",
            labels={
                "srw/thread-id": "tgone",
                "srw.io/component": "agent-workspace",
            },
        )
        mgr, *_ = _make_manager(pods=[pod])  # no thread_rows → row gone
        with patch(
            "orchestrator.services.lifecycle.workspace_manager.asyncio.to_thread",
            side_effect=_fake_to_thread,
        ):
            (inst,) = await mgr.list_instances()
        assert inst.metadata["bound_row_missing"] is True

    @pytest.mark.asyncio
    async def test_fetch_failure_is_not_marked_missing(self):
        # DB error ≠ row gone: metadata stays bare → never reapable.
        mgr, _, _, _, db = _make_manager(pods=[self._orphan_pod()])
        db.get_job = AsyncMock(side_effect=RuntimeError("db down"))
        with patch(
            "orchestrator.services.lifecycle.workspace_manager.asyncio.to_thread",
            side_effect=_fake_to_thread,
        ):
            (inst,) = await mgr.list_instances()
        assert "bound_row_missing" not in inst.metadata
        assert await mgr.is_reapable(inst) is False

    @pytest.mark.asyncio
    async def test_aged_orphan_is_reapable(self, monkeypatch):
        monkeypatch.setenv("WORKSPACE_ORPHAN_GRACE_SECONDS", "900")
        mgr, *_ = _make_manager()
        inst = Instance(
            kind="workspace",
            id="x",
            bound_to="jgone",
            metadata={"bound_row_missing": True, "pod_age_s": 3600.0},
        )
        assert await mgr.is_reapable(inst) is True

    @pytest.mark.asyncio
    async def test_young_orphan_is_not_reapable(self, monkeypatch):
        # Protects the pod-created-but-row-not-yet-persisted window.
        monkeypatch.setenv("WORKSPACE_ORPHAN_GRACE_SECONDS", "900")
        mgr, *_ = _make_manager()
        inst = Instance(
            kind="workspace",
            id="x",
            bound_to="jgone",
            metadata={"bound_row_missing": True, "pod_age_s": 30.0},
        )
        assert await mgr.is_reapable(inst) is False

    @pytest.mark.asyncio
    async def test_unknown_age_orphan_is_not_reapable(self):
        mgr, *_ = _make_manager()
        inst = Instance(
            kind="workspace",
            id="x",
            bound_to="jgone",
            metadata={"bound_row_missing": True, "pod_age_s": None},
        )
        assert await mgr.is_reapable(inst) is False

    @pytest.mark.asyncio
    async def test_orphan_is_clean_and_terminal(self):
        # Clean: no entity can restore a snapshot, and record_attempt would
        # merge into a deleted row (silent no-op → infinite retry).
        # Terminal: delete() reclaims PVC + Service; give_up won't recreate.
        mgr, *_ = _make_manager()
        inst = Instance(
            kind="workspace",
            id="x",
            bound_to="jgone",
            metadata={"bound_row_missing": True, "pod_age_s": 3600.0},
        )
        assert await mgr.is_dirty(inst) is False
        assert mgr._is_terminal(inst) is True

    @pytest.mark.asyncio
    async def test_pvc_backed_orphan_delete_reclaims_pvc_and_service(self):
        mgr, container, *_ = _make_manager()
        container.delete_workspace_pvc = AsyncMock(return_value=True)
        inst = Instance(
            kind="workspace",
            id="workspace-jgone",
            bound_to="jgone",
            metadata={
                "labels": {"srw/job-id": "jgone"},
                "bound_row_missing": True,
                "pod_uid": "11111111-1111-4111-8111-111111111111",
                "volume_ephemeral": False,
            },
        )
        await mgr.delete(inst, grace_s=0)
        _assert_exact_workspace_delete(container, WorkspaceOwner.job("jgone"))
        assert (
            container.prepare_workspace_cleanup_intent.await_args.kwargs[
                "reclaim_shared_resources"
            ]
            is True
        )
        container.delete_workspace_pvc.assert_not_awaited()
        container._delete_service.assert_not_awaited()

    @staticmethod
    def _wire_empty_pvcs(container):
        pvc_list = MagicMock()
        pvc_list.items = []
        container._core_api.list_namespaced_persistent_volume_claim.return_value = (
            pvc_list
        )

    @pytest.mark.asyncio
    async def test_reconciler_tick_reaps_aged_orphan_without_snapshot(
        self, monkeypatch
    ):
        # End-to-end through the reconciler: the aged orphan goes straight to
        # delete — no snapshot capture, no attempt bookkeeping.
        monkeypatch.delenv("WORKSPACE_IMAGE", raising=False)
        monkeypatch.setenv("WORKSPACE_ORPHAN_GRACE_SECONDS", "900")
        mgr, container, _, snapshot, _ = _make_manager(pods=[self._orphan_pod()])
        self._wire_empty_pvcs(container)
        reconciler = InstanceLifecycleReconciler(managers=[mgr])
        with patch(
            "orchestrator.services.lifecycle.workspace_manager.asyncio.to_thread",
            side_effect=_fake_to_thread,
        ):
            report = await reconciler.tick()
        assert report["workspace"]["reaped"] == 1
        _assert_exact_workspace_delete(container, WorkspaceOwner.job("jgone"))
        snapshot.capture_vm_snapshot.assert_not_called()

    @pytest.mark.asyncio
    async def test_reconciler_tick_spares_young_orphan(self, monkeypatch):
        monkeypatch.delenv("WORKSPACE_IMAGE", raising=False)
        monkeypatch.setenv("WORKSPACE_ORPHAN_GRACE_SECONDS", "900")
        mgr, container, _, _, _ = _make_manager(pods=[self._orphan_pod(age_hours=0.01)])
        self._wire_empty_pvcs(container)
        reconciler = InstanceLifecycleReconciler(managers=[mgr])
        with patch(
            "orchestrator.services.lifecycle.workspace_manager.asyncio.to_thread",
            side_effect=_fake_to_thread,
        ):
            report = await reconciler.tick()
        assert report["workspace"]["reaped"] == 0
        container.delete_workspace_with_outcome.assert_not_called()


# =============================================================================
# is_dirty (activity-based; threads total_turns, jobs conservative)
# =============================================================================


class TestIsDirty:
    @pytest.mark.asyncio
    async def test_thread_zero_turns_is_clean(self):
        mgr, *_ = _make_manager()
        inst = Instance(
            kind="workspace",
            id="x",
            bound_to="t1",
            metadata={
                "thread_status": "ended",
                "total_turns": 0,
                "last_snapshot_turns": None,
            },
        )
        assert await mgr.is_dirty(inst) is False

    @pytest.mark.asyncio
    async def test_thread_turns_ahead_of_snapshot_is_dirty(self):
        mgr, *_ = _make_manager()
        inst = Instance(
            kind="workspace",
            id="x",
            bound_to="t1",
            metadata={
                "thread_status": "ended",
                "total_turns": 5,
                "last_snapshot_turns": 2,
            },
        )
        assert await mgr.is_dirty(inst) is True

    @pytest.mark.asyncio
    async def test_thread_turns_equal_snapshot_is_clean(self):
        mgr, *_ = _make_manager()
        inst = Instance(
            kind="workspace",
            id="x",
            bound_to="t1",
            metadata={
                "thread_status": "ended",
                "total_turns": 3,
                "last_snapshot_turns": 3,
            },
        )
        assert await mgr.is_dirty(inst) is False

    @pytest.mark.asyncio
    async def test_thread_with_turns_never_snapshotted_is_dirty(self):
        mgr, *_ = _make_manager()
        inst = Instance(
            kind="workspace",
            id="x",
            bound_to="t1",
            metadata={
                "thread_status": "ended",
                "total_turns": 4,
                "last_snapshot_turns": None,
            },
        )
        assert await mgr.is_dirty(inst) is True

    @pytest.mark.asyncio
    async def test_terminal_job_with_snapshot_is_clean(self):
        # Completed jobs get a completion snapshot — reap without re-capture.
        mgr, *_ = _make_manager()
        inst = Instance(
            kind="workspace",
            id="x",
            bound_to="j1",
            metadata={"job_status": "completed", "snapshot_status": "available"},
        )
        assert await mgr.is_dirty(inst) is False

    @pytest.mark.asyncio
    async def test_job_without_snapshot_is_dirty(self):
        # No job turn-counter → conservative: attempt a snapshot.
        mgr, *_ = _make_manager()
        inst = Instance(
            kind="workspace",
            id="x",
            bound_to="j1",
            metadata={"job_status": "pending_review", "snapshot_status": None},
        )
        assert await mgr.is_dirty(inst) is True


# =============================================================================
# is_state_ephemeral (volume-mode branch)
# =============================================================================


class TestIsStateEphemeral:
    @pytest.mark.asyncio
    async def test_emptydir_is_ephemeral(self):
        mgr, *_ = _make_manager()
        inst = Instance(kind="workspace", id="x", metadata={"volume_ephemeral": True})
        assert await mgr.is_state_ephemeral(inst) is True

    @pytest.mark.asyncio
    async def test_pvc_is_not_ephemeral(self):
        mgr, *_ = _make_manager()
        inst = Instance(kind="workspace", id="x", metadata={"volume_ephemeral": False})
        assert await mgr.is_state_ephemeral(inst) is False

    @pytest.mark.asyncio
    async def test_unknown_defaults_to_ephemeral(self):
        # Default matches today's reality (emptyDir). Conservative for the
        # current fleet; the PVC migration spec flips the default explicitly.
        mgr, *_ = _make_manager()
        inst = Instance(kind="workspace", id="x", metadata={})
        assert await mgr.is_state_ephemeral(inst) is True


class TestIsReachable:
    @pytest.mark.asyncio
    async def test_reachable_when_connect_succeeds(self):
        mgr, *_ = _make_manager()
        mgr._tcp_probe = AsyncMock(return_value=True)
        inst = Instance(kind="workspace", id="x", metadata={"pod_ip": "10.0.0.5"})
        assert await mgr.is_reachable(inst) is True
        mgr._tcp_probe.assert_awaited_once_with("10.0.0.5", 30022)

    @pytest.mark.asyncio
    async def test_unreachable_when_connect_fails(self):
        mgr, *_ = _make_manager()
        mgr._tcp_probe = AsyncMock(return_value=False)
        inst = Instance(kind="workspace", id="x", metadata={"pod_ip": "10.0.0.5"})
        assert await mgr.is_reachable(inst) is False

    @pytest.mark.asyncio
    async def test_unreachable_without_pod_ip(self):
        mgr, *_ = _make_manager()
        mgr._tcp_probe = AsyncMock(return_value=True)
        inst = Instance(kind="workspace", id="x", metadata={})
        assert await mgr.is_reachable(inst) is False
        mgr._tcp_probe.assert_not_called()

    @pytest.mark.asyncio
    async def test_result_is_cached(self):
        mgr, *_ = _make_manager()
        mgr._clock = lambda: 1000.0
        mgr._tcp_probe = AsyncMock(return_value=True)
        inst = Instance(kind="workspace", id="x", metadata={"pod_ip": "10.0.0.5"})
        assert await mgr.is_reachable(inst) is True
        assert await mgr.is_reachable(inst) is True
        mgr._tcp_probe.assert_awaited_once()  # second call served from cache

    @pytest.mark.asyncio
    async def test_cache_expires(self):
        mgr, *_ = _make_manager()
        t = {"now": 1000.0}
        mgr._clock = lambda: t["now"]
        mgr._tcp_probe = AsyncMock(return_value=True)
        inst = Instance(kind="workspace", id="x", metadata={"pod_ip": "10.0.0.5"})
        await mgr.is_reachable(inst)
        t["now"] = 1040.0  # > 30s TTL
        await mgr.is_reachable(inst)
        assert mgr._tcp_probe.await_count == 2


class TestAttemptCounter:
    @pytest.mark.asyncio
    async def test_record_attempt_increments_job_context(self):
        mgr, _, _, _, db = _make_manager()
        db.merge_workspace_container_context = AsyncMock(return_value=True)
        inst = Instance(
            kind="workspace",
            id="workspace-a",
            bound_to="j1",
            metadata={"labels": {"srw/job-id": "j1"}, "snapshot_attempts": 2},
        )
        await mgr.record_attempt(inst)
        db.merge_workspace_container_context.assert_awaited_once_with(
            "j1", {"snapshot_attempts": 3}
        )

    @pytest.mark.asyncio
    async def test_record_attempt_increments_thread_context(self):
        mgr, _, _, _, db = _make_manager()
        db.merge_thread_workspace_context = AsyncMock(return_value=True)
        inst = Instance(
            kind="workspace",
            id="ws-thread-a",
            bound_to="t1",
            metadata={"labels": {"srw/thread-id": "t1"}, "snapshot_attempts": 0},
        )
        await mgr.record_attempt(inst)
        db.merge_thread_workspace_context.assert_awaited_once_with(
            "t1", {"snapshot_attempts": 1}
        )

    @pytest.mark.asyncio
    async def test_exhausted_true_at_threshold(self, monkeypatch):
        monkeypatch.setenv("WORKSPACE_SNAPSHOT_MAX_ATTEMPTS", "5")
        mgr, *_ = _make_manager()
        inst = Instance(kind="workspace", id="x", metadata={"snapshot_attempts": 5})
        assert await mgr.attempts_exhausted(inst) is True

    @pytest.mark.asyncio
    async def test_exhausted_false_below_threshold(self, monkeypatch):
        monkeypatch.setenv("WORKSPACE_SNAPSHOT_MAX_ATTEMPTS", "5")
        mgr, *_ = _make_manager()
        inst = Instance(kind="workspace", id="x", metadata={"snapshot_attempts": 4})
        assert await mgr.attempts_exhausted(inst) is False


_GIVE_UP_MODES = pytest.mark.parametrize(
    "completion_lifecycle", [False, True], ids=["legacy", "completion_lifecycle"]
)


def _give_up_manager(completion_lifecycle: bool, status: str):
    mgr, container, *_ = _make_manager(
        job_rows={"j1": {"status": status, "context": {}}},
        completion_commands_enabled=completion_lifecycle,
    )
    assert (mgr._completion_lifecycle is not None) is completion_lifecycle
    container.create_workspace = AsyncMock(return_value=True)
    return mgr, container


def _give_up_inst(status: str, **metadata) -> Instance:
    return Instance(
        kind="workspace",
        id="workspace-j1",
        bound_to="j1",
        metadata={
            "labels": {"srw/job-id": "j1"},
            "job_status": status,
            "pod_uid": "11111111-1111-4111-8111-111111111111",
            **metadata,
        },
    )


class TestGiveUpUnfinishedWithoutVolume:
    @_GIVE_UP_MODES
    @pytest.mark.asyncio
    async def test_give_up_keeps_an_unfinished_pod_without_a_volume(
        self, completion_lifecycle
    ):
        mgr, container = _give_up_manager(completion_lifecycle, "pending_review")
        inst = _give_up_inst("pending_review", volume_ephemeral=True)

        assert await mgr.give_up(inst, grace_s=0) is False

        container.prepare_workspace_cleanup_intent.assert_not_awaited()
        container.reconcile_workspace_cleanup_intent.assert_not_awaited()
        container.delete_workspace.assert_not_awaited()
        container.delete_workspace_with_outcome.assert_not_awaited()
        container.create_workspace.assert_not_awaited()

    @_GIVE_UP_MODES
    @pytest.mark.asyncio
    async def test_give_up_deletes_a_finished_pod_without_a_volume(
        self, completion_lifecycle
    ):
        mgr, container = _give_up_manager(completion_lifecycle, "failed")
        inst = _give_up_inst("failed", volume_ephemeral=True)

        assert await mgr.give_up(inst, grace_s=0) is True

        _assert_exact_workspace_delete(container, WorkspaceOwner.job("j1"))
        container.create_workspace.assert_not_awaited()

    @_GIVE_UP_MODES
    @pytest.mark.asyncio
    async def test_give_up_recreates_an_unfinished_pod_on_its_volume(
        self, completion_lifecycle
    ):
        mgr, container = _give_up_manager(completion_lifecycle, "paused")
        inst = _give_up_inst("paused", volume_ephemeral=False)

        assert await mgr.give_up(inst, grace_s=0) is True

        _assert_exact_workspace_delete(container, WorkspaceOwner.job("j1"))
        container.create_workspace.assert_awaited_once_with(WorkspaceOwner.job("j1"))

    @_GIVE_UP_MODES
    @pytest.mark.asyncio
    async def test_give_up_deletes_an_orphan_without_a_volume(
        self, completion_lifecycle
    ):
        mgr, container = _give_up_manager(completion_lifecycle, "pending_review")
        inst = _give_up_inst(
            "pending_review", volume_ephemeral=True, bound_row_missing=True
        )

        assert await mgr.give_up(inst, grace_s=0) is True

        _assert_exact_workspace_delete(container, WorkspaceOwner.job("j1"))
        container.create_workspace.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_refused_give_up_leaves_no_claim_behind(self, caplog):
        mgr, container = _give_up_manager(True, "pending_review")
        inst = _give_up_inst("pending_review", volume_ephemeral=True)

        with caplog.at_level("WARNING"):
            assert await mgr.give_up(inst, grace_s=0) is False

        assert "retaining bounded claim" not in caplog.text
        assert "did not settle conclusively" not in caplog.text

    @pytest.mark.asyncio
    async def test_refused_give_up_completes_the_reapers_own_permit(self):
        mgr, container = _give_up_manager(True, "pending_review")
        permit = LifecycleActionPermit(MagicMock(local=True))
        inst = _give_up_inst(
            "pending_review",
            volume_ephemeral=True,
            _completion_lifecycle_permit=permit,
        )

        assert await mgr.give_up(inst, grace_s=0) is False

        assert permit.completed is True
        # Still local, so the reaper logs "deleted nothing" and counts no force.
        assert permit.local is True
        container.prepare_workspace_cleanup_intent.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_legacy_give_up_returns_false_when_the_delete_is_refused(self):
        mgr, container = _give_up_manager(False, "paused")
        container.prepare_workspace_cleanup_intent = AsyncMock(
            side_effect=RuntimeError("admission refused")
        )
        inst = _give_up_inst("paused", volume_ephemeral=False)

        assert await mgr.give_up(inst, grace_s=0) is False
        container.create_workspace.assert_not_awaited()


class TestGiveUp:
    @pytest.mark.asyncio
    async def test_ephemeral_give_up_deletes(self):
        mgr, container, *_ = _make_manager()
        inst = Instance(
            kind="workspace",
            id="workspace-a",
            bound_to="j1",
            metadata={
                "labels": {"srw/job-id": "j1"},
                "job_status": "failed",  # finished: nothing left to lose
                "pod_uid": "11111111-1111-4111-8111-111111111111",
                "volume_ephemeral": True,
            },
        )
        await mgr.give_up(inst, grace_s=0)
        _assert_exact_workspace_delete(container, WorkspaceOwner.job("j1"))

    @pytest.mark.asyncio
    async def test_pvc_give_up_recreates_keeps_pvc(self):
        mgr, container, *_ = _make_manager()
        container.create_workspace = AsyncMock(return_value=True)
        container.delete_workspace_pvc = AsyncMock(return_value=True)
        inst = Instance(
            kind="workspace",
            id="workspace-a",
            bound_to="j1",
            metadata={
                "labels": {"srw/job-id": "j1"},
                "pod_uid": "11111111-1111-4111-8111-111111111111",
                "volume_ephemeral": False,
            },
        )
        await mgr.give_up(inst, grace_s=0)
        _assert_exact_workspace_delete(container, WorkspaceOwner.job("j1"))
        container.create_workspace.assert_awaited_once_with(WorkspaceOwner.job("j1"))
        container.delete_workspace_pvc.assert_not_called()  # PVC must survive

    @pytest.mark.asyncio
    async def test_kubernetes_snapshot_refusal_does_not_reset_attempt_counter(self):
        mgr, _, _, snapshot, db = _make_manager()
        db.merge_workspace_container_context = AsyncMock(return_value=True)
        snapshot.capture_vm_snapshot = AsyncMock(return_value=True)
        inst = Instance(
            kind="workspace",
            id="workspace-a",
            bound_to="j1",
            metadata={"labels": {"srw/job-id": "j1"}, "pod_ip": "10.0.0.5"},
        )
        ref = await mgr.snapshot(inst)
        assert ref is None
        snapshot.capture_vm_snapshot.assert_not_awaited()
        db.merge_workspace_container_context.assert_not_awaited()


def _make_pvc(name: str, job_id: str | None = None, thread_id: str | None = None):
    """A PVC as the sweep sees it: name + owner label.

    ``thread_id`` stamps ``srw/thread-id`` the way both provisioners do for
    session claims (workspace pod ``pvc-ws-thread-*``, agent pod
    ``pvc-agent-s-*``); neither label set makes the claim foreign.
    """
    pvc = MagicMock()
    pvc.metadata.name = name
    labels: dict[str, str] = {}
    if job_id:
        labels["srw/job-id"] = job_id
    if thread_id:
        labels["srw/thread-id"] = thread_id
    pvc.metadata.labels = labels
    return pvc


def _terminal_job_row(status: str = "completed") -> dict:
    return {
        "status": status,
        "execution_lane": "pinned",
        "context": {
            "workspace_container": {
                "status": "deleted",
                "provisioner": "k8s",
                "_runtime_incarnation": ("11111111-1111-4111-8111-111111111111"),
            }
        },
    }


# =============================================================================
# delete() — terminal PVC reclaim (Branch a leak guard)
# =============================================================================


class TestDeleteTerminalPvc:
    @pytest.mark.asyncio
    async def test_terminal_job_pvc_backed_deletes_pvc(self):
        mgr, container, *_ = _make_manager()
        container.delete_workspace_pvc = AsyncMock(return_value=True)
        inst = Instance(
            kind="workspace",
            id="workspace-a",
            bound_to="j1",
            metadata={
                "labels": {"srw/job-id": "j1"},
                "job_status": "completed",
                "pod_uid": "11111111-1111-4111-8111-111111111111",
                "volume_ephemeral": False,
            },
        )
        await mgr.delete(inst, grace_s=0)
        _assert_exact_workspace_delete(container, WorkspaceOwner.job("j1"))
        assert (
            container.prepare_workspace_cleanup_intent.await_args.kwargs[
                "reclaim_shared_resources"
            ]
            is True
        )
        # Reconciliation owns exact captured PVC/Service cleanup and the final
        # owner projection in one durable protocol.
        container.delete_workspace_pvc.assert_not_awaited()
        container._delete_service.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_reaped_emptydir_with_snapshot_marked_suspended(self):
        # Reap-and-restore: a NON-terminal emptyDir pod whose state made it to
        # S3 flips to 'suspended' so the next dispatch restores instead of
        # re-creating a blank pod.
        mgr, container, _, _, db = _make_manager()
        inst = Instance(
            kind="workspace",
            id="workspace-a",
            bound_to="j1",
            metadata={
                "labels": {"srw/job-id": "j1"},
                "job_status": "paused",
                "pod_uid": "11111111-1111-4111-8111-111111111111",
                "volume_ephemeral": True,
                "snapshot_status": "available",
            },
        )
        await mgr.delete(inst, grace_s=0)
        _assert_exact_workspace_delete(container, WorkspaceOwner.job("j1"))
        prepare = container.prepare_workspace_cleanup_intent.await_args.kwargs
        assert prepare["target_disposition"] == "suspended"
        assert prepare["snapshot_restore_required"] is True
        assert prepare["reclaim_shared_resources"] is False
        db.merge_workspace_container_context_if_runtime.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_reaped_emptydir_without_snapshot_not_marked_suspended(self):
        mgr, container, _, _, db = _make_manager()
        inst = Instance(
            kind="workspace",
            id="workspace-a",
            bound_to="j1",
            metadata={
                "labels": {"srw/job-id": "j1"},
                "job_status": "paused",
                "pod_uid": "11111111-1111-4111-8111-111111111111",
                "volume_ephemeral": True,
            },
        )
        await mgr.delete(inst, grace_s=0)
        _assert_exact_workspace_delete(container, WorkspaceOwner.job("j1"))
        assert (
            container.prepare_workspace_cleanup_intent.await_args.kwargs[
                "target_disposition"
            ]
            == "deleted"
        )
        db.merge_workspace_container_context.assert_not_called()

    @pytest.mark.asyncio
    async def test_reaped_pvc_backed_not_marked_suspended(self):
        # PVC state survives on the volume; an S3 extract could roll newer
        # files back — the restore arm must not fire.
        mgr, container, _, _, db = _make_manager()
        inst = Instance(
            kind="workspace",
            id="workspace-a",
            bound_to="j1",
            metadata={
                "labels": {"srw/job-id": "j1"},
                "job_status": "paused",
                "pod_uid": "11111111-1111-4111-8111-111111111111",
                "volume_ephemeral": False,
                "snapshot_status": "available",
            },
        )
        await mgr.delete(inst, grace_s=0)
        _assert_exact_workspace_delete(container, WorkspaceOwner.job("j1"))
        assert (
            container.prepare_workspace_cleanup_intent.await_args.kwargs[
                "target_disposition"
            ]
            == "deleted"
        )
        db.merge_workspace_container_context.assert_not_called()

    @pytest.mark.asyncio
    async def test_terminal_job_not_marked_suspended(self):
        mgr, container, _, _, db = _make_manager()
        container.delete_workspace_pvc = AsyncMock(return_value=True)
        inst = Instance(
            kind="workspace",
            id="workspace-a",
            bound_to="j1",
            metadata={
                "labels": {"srw/job-id": "j1"},
                "job_status": "completed",
                "pod_uid": "11111111-1111-4111-8111-111111111111",
                "volume_ephemeral": True,
                "snapshot_status": "available",
            },
        )
        await mgr.delete(inst, grace_s=0)
        _assert_exact_workspace_delete(container, WorkspaceOwner.job("j1"))
        db.merge_workspace_container_context.assert_not_called()

    @pytest.mark.asyncio
    async def test_kubernetes_snapshot_refusal_does_not_stamp_instance_metadata(self):
        mgr, _, _, snapshot, db = _make_manager()
        inst = Instance(
            kind="workspace",
            id="workspace-a",
            bound_to="j1",
            metadata={"labels": {"srw/job-id": "j1"}, "pod_ip": "10.0.0.7"},
        )
        ref = await mgr.snapshot(inst)
        assert ref is None
        assert "snapshot_status" not in inst.metadata
        snapshot.capture_vm_snapshot.assert_not_awaited()
        db.merge_workspace_container_context.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_idle_job_pvc_backed_keeps_pvc(self):
        mgr, container, *_ = _make_manager()
        container.delete_workspace_pvc = AsyncMock(return_value=True)
        inst = Instance(
            kind="workspace",
            id="workspace-a",
            bound_to="j1",
            metadata={
                "labels": {"srw/job-id": "j1"},
                "job_status": "paused",  # idle, NOT terminal → reattach next dispatch
                "pod_uid": "11111111-1111-4111-8111-111111111111",
                "volume_ephemeral": False,
            },
        )
        await mgr.delete(inst, grace_s=0)
        _assert_exact_workspace_delete(container, WorkspaceOwner.job("j1"))
        container.delete_workspace_pvc.assert_not_called()
        # Idle keeps the Service too (stable DNS persists for the resume).
        container._delete_service.assert_not_called()

    @pytest.mark.asyncio
    async def test_terminal_job_emptydir_does_not_delete_pvc(self):
        mgr, container, *_ = _make_manager()
        container.delete_workspace_pvc = AsyncMock(return_value=True)
        inst = Instance(
            kind="workspace",
            id="workspace-a",
            bound_to="j1",
            metadata={
                "labels": {"srw/job-id": "j1"},
                "job_status": "completed",
                "volume_ephemeral": True,  # emptyDir → there is no PVC
            },
        )
        await mgr.delete(inst, grace_s=0)
        container.delete_workspace_pvc.assert_not_called()

    @pytest.mark.asyncio
    async def test_ended_thread_keeps_its_pvc_because_it_is_resumable(self):
        """THE session invariant: ending a session must not destroy its volume.

        'ended' is terminal for the POD and not for the VOLUME. The agent's
        idle-archive handler flips a thread to 'ended' after 30 idle minutes,
        and ``resume_thread`` requires exactly that status to bring the session
        back — so reclaiming here would delete a user's working tree on a coffee
        break, which is strictly worse than the emptyDir behavior PVCs replace.
        The pod still goes (that is how idle suspend saves money).
        """
        mgr, container, *_ = _make_manager()
        container.delete_workspace_pvc = AsyncMock(return_value=True)
        inst = Instance(
            kind="workspace",
            id="ws-thread-a",
            bound_to="t1",
            metadata={
                "labels": {"srw/thread-id": "t1"},
                "thread_status": "ended",
                "pod_uid": "11111111-1111-4111-8111-111111111111",
                "volume_ephemeral": False,
            },
        )
        await mgr.delete(inst, grace_s=0)
        _assert_exact_workspace_delete(container, WorkspaceOwner.session("t1"))
        container.delete_workspace_pvc.assert_not_called()
        # The Service follows the volume here, not the pod: a resume reattaches
        # the claim and the stable DNS should still point at it.
        container._delete_service.assert_not_called()

    @pytest.mark.asyncio
    async def test_no_thread_status_licenses_a_volume_delete(self):
        """Not just 'ended' — no thread status at all licenses a volume delete.

        'suspended' and 'active' are equally resumable, and the day someone adds
        a new one it must default to keeping data. Only the row going away
        reclaims (see the sibling below).
        """
        for status in ("ended", "suspended", "active"):
            mgr, container, *_ = _make_manager()
            container.delete_workspace_pvc = AsyncMock(return_value=True)
            inst = Instance(
                kind="workspace",
                id="ws-thread-a",
                bound_to="t1",
                metadata={
                    "labels": {"srw/thread-id": "t1"},
                    "thread_status": status,
                    "pod_uid": "11111111-1111-4111-8111-111111111111",
                    "volume_ephemeral": False,
                },
            )
            assert mgr._is_volume_reclaimable(inst) is False, status
            await mgr.delete(inst, grace_s=0)
            _assert_exact_workspace_delete(container, WorkspaceOwner.session("t1"))
            container.delete_workspace_pvc.assert_not_called()

    @pytest.mark.asyncio
    async def test_deleted_thread_pvc_backed_reclaims_with_session_owner(self):
        """The one session case that DOES reclaim: the thread row is gone.

        Thread deletion is a hard ``DELETE FROM threads`` — there is no 'deleted'
        status to read — so ``bound_row_missing`` is the only deletion signal,
        and it is set only when the lookup succeeded and found nothing.
        """
        mgr, container, *_ = _make_manager()
        container.delete_workspace_pvc = AsyncMock(return_value=True)
        inst = Instance(
            kind="workspace",
            id="ws-thread-a",
            bound_to="t1",
            metadata={
                "labels": {"srw/thread-id": "t1"},
                "bound_row_missing": True,
                "pod_uid": "11111111-1111-4111-8111-111111111111",
                "volume_ephemeral": False,
            },
        )
        assert mgr._is_volume_reclaimable(inst) is True
        await mgr.delete(inst, grace_s=0)
        _assert_exact_workspace_delete(container, WorkspaceOwner.session("t1"))
        assert (
            container.prepare_workspace_cleanup_intent.await_args.kwargs[
                "reclaim_shared_resources"
            ]
            is True
        )
        container.delete_workspace_pvc.assert_not_awaited()
        container._delete_service.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_unknown_binding_never_reclaims(self):
        """A failed DB lookup leaves the metadata bare — and bare must mean keep.

        The fall-through has to be "keep": a leaked 10Gi volume is an
        operational annoyance the backstop sweep collects later; a deleted one
        is unrecoverable.
        """
        mgr, container, *_ = _make_manager()
        container.delete_workspace_pvc = AsyncMock(return_value=True)
        inst = Instance(
            kind="workspace",
            id="ws-thread-a",
            bound_to="t1",
            metadata={"labels": {"srw/thread-id": "t1"}, "volume_ephemeral": False},
        )
        assert mgr._is_volume_reclaimable(inst) is False
        await mgr.delete(inst, grace_s=0)
        container.delete_workspace_pvc.assert_not_called()

    @pytest.mark.asyncio
    async def test_terminal_job_still_reclaims_its_volume(self):
        """Regression guard for the asymmetry: jobs are unchanged. A finished
        job is finished forever, so its volume goes with it — that is the
        "PVC dies when the job dies" guard Branch (a) shipped on.
        (test_terminal_job_pvc_backed_deletes_pvc covers the delete() wiring;
        this pins the predicate across the whole terminal set.)"""
        mgr, *_ = _make_manager()
        for status in ("completed", "failed", "cancelled"):
            inst = Instance(
                kind="workspace",
                id="workspace-a",
                bound_to="j1",
                metadata={
                    "labels": {"srw/job-id": "j1"},
                    "job_status": status,
                    "volume_ephemeral": False,
                },
            )
            assert mgr._is_volume_reclaimable(inst) is True, status

    @pytest.mark.asyncio
    async def test_pod_delete_failure_skips_pvc_delete(self):
        mgr, container, *_ = _make_manager()
        container.reconcile_workspace_cleanup_intent = AsyncMock(
            side_effect=RuntimeError("boom")
        )
        container.delete_workspace_pvc = AsyncMock(return_value=True)
        inst = Instance(
            kind="workspace",
            id="workspace-a",
            bound_to="j1",
            metadata={
                "labels": {"srw/job-id": "j1"},
                "job_status": "completed",
                "volume_ephemeral": False,
            },
        )
        await mgr.delete(inst, grace_s=0)
        # If we couldn't even delete the pod, don't delete the volume.
        container.delete_workspace_pvc.assert_not_called()


class TestGiveUpTerminal:
    @pytest.mark.asyncio
    async def test_terminal_pvc_give_up_reclaims_and_does_not_recreate(self):
        mgr, container, *_ = _make_manager()
        container.create_workspace = AsyncMock(return_value=True)
        container.delete_workspace_pvc = AsyncMock(return_value=True)
        inst = Instance(
            kind="workspace",
            id="workspace-a",
            bound_to="j1",
            metadata={
                "labels": {"srw/job-id": "j1"},
                "job_status": "failed",  # terminal
                "pod_uid": "11111111-1111-4111-8111-111111111111",
                "volume_ephemeral": False,
            },
        )
        await mgr.give_up(inst, grace_s=0)
        _assert_exact_workspace_delete(container, WorkspaceOwner.job("j1"))
        assert (
            container.prepare_workspace_cleanup_intent.await_args.kwargs[
                "reclaim_shared_resources"
            ]
            is True
        )
        # Cleanup is owned by the durable reconciler; give_up must not recreate.
        container.delete_workspace_pvc.assert_not_awaited()
        container.create_workspace.assert_not_called()


# =============================================================================
# reap_orphans() — backstop PVC GC
# =============================================================================


class TestReapOrphans:
    @staticmethod
    def _wire_pvcs(container, pvcs):
        pvc_list = MagicMock()
        pvc_list.items = pvcs
        container._core_api.list_namespaced_persistent_volume_claim.return_value = (
            pvc_list
        )
        container._delete_pvc = AsyncMock(return_value=True)

    @pytest.mark.asyncio
    async def test_reaps_terminal_job_pvc_with_no_live_pod(self):
        mgr, container, _, _, _ = _make_manager(
            pods=[], job_rows={"jdone": _terminal_job_row()}
        )
        self._wire_pvcs(container, [_make_pvc("pvc-workspace-jdone", "jdone")])
        with patch(
            "orchestrator.services.lifecycle.workspace_manager.asyncio.to_thread",
            side_effect=_fake_to_thread,
        ):
            n = await mgr.reap_orphans()
        assert n == 1
        container.prepare_workspace_cleanup_intent.assert_awaited_once_with(
            WorkspaceOwner.job("jdone"),
            expected_runtime_incarnation=("11111111-1111-4111-8111-111111111111"),
            target_disposition="deleted",
            reclaim_shared_resources=True,
            admission_source="automatic",
        )
        container.reconcile_workspace_cleanup_intent.assert_awaited_once_with(
            WorkspaceOwner.job("jdone"),
            expected_runtime_incarnation=("11111111-1111-4111-8111-111111111111"),
            intent_generation=7,
            respect_end_snapshot_hold=True,
        )
        container._delete_pvc.assert_not_awaited()
        container._delete_service.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_completion_owner_blocks_orphan_pvc_then_done_allows_reap(self):
        mgr, container, _, _, db = _make_manager(
            pods=[],
            job_rows={"jdone": _terminal_job_row()},
            completion_commands_enabled=True,
        )
        self._wire_pvcs(container, [_make_pvc("pvc-workspace-jdone", "jdone")])
        command = {"route": "stand_down"}
        conn = db.acquire.return_value.__aenter__.return_value
        base_fetchrow = conn.fetchrow.side_effect

        async def _fetchrow(sql, *args):
            if "job_completion_sweep_exclusions" in sql and command["route"]:
                return {
                    "command_id": "44444444-4444-4444-8444-444444444444",
                    "route": command["route"],
                }
            return await base_fetchrow(sql, *args)

        conn.fetchrow.side_effect = _fetchrow

        with patch(
            "orchestrator.services.lifecycle.workspace_manager.asyncio.to_thread",
            side_effect=_fake_to_thread,
        ):
            assert await mgr.reap_orphans() == 0
        container._delete_pvc.assert_not_awaited()
        container._delete_service.assert_not_awaited()

        command["route"] = None
        # Model the successful jobs-row marker write/clear used by the second
        # pass; the first pass stands down before reaching either statement.
        routed_fetchrow = conn.fetchrow.side_effect

        async def _claiming_fetchrow(sql, *args):
            if "UPDATE jobs" in sql and "RETURNING" in sql:
                return {"id": args[0], "context": {}}
            return await routed_fetchrow(sql, *args)

        conn.fetchrow.side_effect = _claiming_fetchrow
        with patch(
            "orchestrator.services.lifecycle.workspace_manager.asyncio.to_thread",
            side_effect=_fake_to_thread,
        ):
            assert await mgr.reap_orphans() == 1
        container.prepare_workspace_cleanup_intent.assert_awaited_once_with(
            WorkspaceOwner.job("jdone"),
            expected_runtime_incarnation=("11111111-1111-4111-8111-111111111111"),
            target_disposition="deleted",
            reclaim_shared_resources=True,
            admission_source="automatic",
        )
        container._delete_pvc.assert_not_awaited()
        container._delete_service.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_failed_identity_probe_releases_the_orphan_pvc_claim(self):
        """lifecycle_reap_failure_parks_running_stateless_job: the incident's
        failure was a read-only identity capture (a ws_client handshake error)
        under a lifecycle claim. No teardown I/O happened, so the claim must be
        released rather than fencing the job's controls for the whole 2 h
        lifecycle lease — and one failing PVC must not abort the sweep."""
        from orchestrator.services.container_provisioner import (
            WorkspaceRuntimeAuthorityError,
        )

        mgr, container, _, _, db = _make_manager(
            pods=[],
            job_rows={
                "jdone": _terminal_job_row(),
                "jnext": _terminal_job_row("failed"),
            },
            completion_commands_enabled=True,
        )
        self._wire_pvcs(
            container,
            [
                _make_pvc("pvc-workspace-jdone", "jdone"),
                _make_pvc("pvc-workspace-jnext", "jnext"),
            ],
        )
        container.capture_workspace_teardown_identity.side_effect = (
            WorkspaceRuntimeAuthorityError("workspace Pod identity capture failed")
        )

        with patch(
            "orchestrator.services.lifecycle.workspace_manager.asyncio.to_thread",
            side_effect=_fake_to_thread,
        ):
            assert await mgr.reap_orphans() == 0

        assert container.capture_workspace_teardown_identity.await_count == 2
        container.prepare_workspace_cleanup_intent.assert_not_awaited()
        container.reconcile_workspace_cleanup_intent.assert_not_awaited()
        conn = db.acquire.return_value.__aenter__.return_value
        released = [
            call.args[1]  # (sql, job_id, claim_id)
            for call in conn.fetchrow.await_args_list
            if "- '_completion_control_claim'" in str(call.args[0])
        ]
        assert released == ["jdone", "jnext"]

    @pytest.mark.asyncio
    async def test_control_marker_blocks_orphan_pvc_destructive_recheck(self):
        mgr, container, _, _, db = _make_manager(
            pods=[],
            job_rows={"jdone": _terminal_job_row()},
            completion_commands_enabled=True,
            completion_control_active=True,
        )
        self._wire_pvcs(container, [_make_pvc("pvc-workspace-jdone", "jdone")])

        with patch(
            "orchestrator.services.lifecycle.workspace_manager.asyncio.to_thread",
            side_effect=_fake_to_thread,
        ):
            assert await mgr.reap_orphans() == 0

        container._delete_pvc.assert_not_awaited()
        container._delete_service.assert_not_awaited()
        conn = db.acquire.return_value.__aenter__.return_value
        assert any(
            "FROM jobs" in str(call.args[0]) and "FOR UPDATE" in str(call.args[0])
            for call in conn.fetchrow.await_args_list
        )

    @pytest.mark.asyncio
    async def test_retains_pvc_whose_job_row_is_gone_without_exact_authority(self):
        # A name and missing row do not prove the retired runtime/process zero.
        mgr, container, _, _, _ = _make_manager(pods=[], thread_rows={})
        self._wire_pvcs(container, [_make_pvc("pvc-workspace-jgone", "jgone")])
        with patch(
            "orchestrator.services.lifecycle.workspace_manager.asyncio.to_thread",
            side_effect=_fake_to_thread,
        ):
            n = await mgr.reap_orphans()
        assert n == 0
        container.prepare_workspace_cleanup_intent.assert_not_awaited()
        container._delete_pvc.assert_not_awaited()
        container._delete_service.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_skips_active_job_pvc(self):
        mgr, container, _, _, _ = _make_manager(
            pods=[], job_rows={"jrun": {"status": "processing", "context": {}}}
        )
        self._wire_pvcs(container, [_make_pvc("pvc-workspace-jrun", "jrun")])
        with patch(
            "orchestrator.services.lifecycle.workspace_manager.asyncio.to_thread",
            side_effect=_fake_to_thread,
        ):
            n = await mgr.reap_orphans()
        assert n == 0
        container._delete_pvc.assert_not_called()

    @pytest.mark.asyncio
    async def test_skips_pvc_with_live_pod(self):
        # Terminal job but a pod still exists → instance path owns teardown.
        pod = _make_pod("workspace-jlive", labels={"srw/job-id": "jlive"})
        mgr, container, _, _, _ = _make_manager(
            pods=[pod], job_rows={"jlive": _terminal_job_row()}
        )
        self._wire_pvcs(container, [_make_pvc("pvc-workspace-jlive", "jlive")])
        with patch(
            "orchestrator.services.lifecycle.workspace_manager.asyncio.to_thread",
            side_effect=_fake_to_thread,
        ):
            n = await mgr.reap_orphans()
        assert n == 0
        container._delete_pvc.assert_not_called()

    @pytest.mark.asyncio
    async def test_skips_unlabeled_and_foreign_pvcs(self):
        mgr, container, _, _, _ = _make_manager(pods=[], thread_rows={})
        self._wire_pvcs(
            container,
            [
                _make_pvc("srw-workspace"),  # shared scratch PVC, no job-id label
                _make_pvc("some-other-pvc", "jx"),  # job-id but wrong name prefix
            ],
        )
        with patch(
            "orchestrator.services.lifecycle.workspace_manager.asyncio.to_thread",
            side_effect=_fake_to_thread,
        ):
            n = await mgr.reap_orphans()
        assert n == 0
        container._delete_pvc.assert_not_called()

    @pytest.mark.asyncio
    async def test_db_lookup_error_does_not_delete(self):
        # A transient DB error must NOT masquerade as "job gone".
        mgr, container, _, _, db = _make_manager(pods=[])
        db.acquire = MagicMock(side_effect=RuntimeError("db down"))
        self._wire_pvcs(container, [_make_pvc("pvc-workspace-jerr", "jerr")])
        with patch(
            "orchestrator.services.lifecycle.workspace_manager.asyncio.to_thread",
            side_effect=_fake_to_thread,
        ):
            n = await mgr.reap_orphans()
        assert n == 0
        container._delete_pvc.assert_not_called()

    @pytest.mark.asyncio
    async def test_noop_when_k8s_unavailable(self):
        mgr, container, _, _, _ = _make_manager(k8s_available=False)
        n = await mgr.reap_orphans()
        assert n == 0

    @pytest.mark.asyncio
    async def test_reconciles_pending_cleanup_intents_without_a_live_pod_or_pvc(self):
        mgr, container, _, _, _ = _make_manager(pods=[])
        self._wire_pvcs(container, [])
        reconcile_pending = AsyncMock(
            return_value={"settled": 1, "superseded": 1, "retryable": 2}
        )

        with patch.object(
            type(container),
            "reconcile_pending_workspace_cleanup_intents",
            reconcile_pending,
            create=True,
        ):
            n = await mgr.reap_orphans()

        assert n == 2
        reconcile_pending.assert_awaited_once_with(container, limit=25)
        container._delete_pvc.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_terminal_cleanup_lost_response_replays_same_intent(self):
        mgr, container, _, _, _ = _make_manager(
            pods=[], job_rows={"jdone": _terminal_job_row()}
        )
        self._wire_pvcs(container, [_make_pvc("pvc-workspace-jdone", "jdone")])
        container.reconcile_workspace_cleanup_intent.side_effect = [
            RuntimeError("response lost after settlement"),
            WorkspaceCleanupOutcome("settled", 7),
        ]

        with patch(
            "orchestrator.services.lifecycle.workspace_manager.asyncio.to_thread",
            side_effect=_fake_to_thread,
        ):
            assert await mgr.reap_orphans() == 0
            assert await mgr.reap_orphans() == 1

        assert container.prepare_workspace_cleanup_intent.await_count == 2
        for call in container.prepare_workspace_cleanup_intent.await_args_list:
            assert call.kwargs["expected_runtime_incarnation"] == (
                "11111111-1111-4111-8111-111111111111"
            )
            assert call.kwargs["target_disposition"] == "deleted"
            assert call.kwargs["reclaim_shared_resources"] is True
        assert [
            call.kwargs["intent_generation"]
            for call in container.reconcile_workspace_cleanup_intent.await_args_list
        ] == [7, 7]
        container._delete_pvc.assert_not_awaited()
        container._delete_service.assert_not_awaited()

    @pytest.mark.asyncio
    @pytest.mark.parametrize("commands", [False, True])
    async def test_a_cleanup_that_was_settled_before_is_not_counted_again(
        self, caplog, commands
    ):
        """A finished job's claim name can stay in use: another claim, put
        back from a backup, has it. Every tick lists that claim."""
        mgr, container, _, _, db = _make_manager(
            pods=[],
            job_rows={"jdone": _terminal_job_row()},
            completion_commands_enabled=commands,
        )
        self._wire_pvcs(container, [_make_pvc("pvc-workspace-jdone", "jdone")])
        prepare = container.prepare_workspace_cleanup_intent.side_effect
        results = iter([None, "settled", "settled"])

        async def prepared(*args, **kwargs):
            intent = await prepare(*args, **kwargs)
            return {**intent, "result_kind": next(results)}

        container.prepare_workspace_cleanup_intent.side_effect = prepared
        conn = db.acquire.return_value.__aenter__.return_value
        fetchrow = conn.fetchrow.side_effect

        async def claiming(sql, *args):
            if "UPDATE jobs" in sql and "RETURNING" in sql:
                return {"id": args[0], "context": {}}
            return await fetchrow(sql, *args)

        conn.fetchrow.side_effect = claiming

        with (
            patch(
                "orchestrator.services.lifecycle.workspace_manager.asyncio.to_thread",
                side_effect=_fake_to_thread,
            ),
            patch.object(
                LifecycleActionPermit,
                "complete",
                autospec=True,
                side_effect=LifecycleActionPermit.complete,
            ) as complete,
            caplog.at_level(logging.INFO),
        ):
            counted = [await mgr.reap_orphans() for _ in range(3)]

        assert counted == [1, 0, 0]
        # Every pass gives the job's controls free again.
        assert complete.call_count == (3 if commands else 0)
        lines = [r.getMessage() for r in caplog.records]
        assert len([m for m in lines if "resources reconciled" in m]) == 1
        assert len([m for m in lines if "cleanup reconciler settled" in m]) == 1

    @pytest.mark.asyncio
    async def test_terminal_row_without_runtime_receipt_is_retained(self):
        mgr, container, _, _, _ = _make_manager(
            pods=[],
            job_rows={
                "jlegacy": {
                    "status": "completed",
                    "execution_lane": "pinned",
                    "context": {"workspace_container": {"provisioner": "k8s"}},
                }
            },
        )
        self._wire_pvcs(container, [_make_pvc("pvc-workspace-jlegacy", "jlegacy")])

        with patch(
            "orchestrator.services.lifecycle.workspace_manager.asyncio.to_thread",
            side_effect=_fake_to_thread,
        ):
            assert await mgr.reap_orphans() == 0

        container.prepare_workspace_cleanup_intent.assert_not_awaited()
        container._delete_pvc.assert_not_awaited()
        container._delete_service.assert_not_awaited()


class TestReapOrphanSessionPvcs:
    """Missing session owners are retained until exact teardown proof exists."""

    @staticmethod
    def _wire_pvcs(container, pvcs):
        pvc_list = MagicMock()
        pvc_list.items = pvcs
        container._core_api.list_namespaced_persistent_volume_claim.return_value = (
            pvc_list
        )
        container._delete_pvc = AsyncMock(return_value=True)

    @pytest.mark.asyncio
    async def test_retains_workspace_pvc_whose_thread_row_is_gone(self):
        mgr, container, _, _, _ = _make_manager(pods=[], thread_rows={})
        self._wire_pvcs(
            container, [_make_pvc("pvc-ws-thread-tgone", thread_id="tgone")]
        )
        with patch(
            "orchestrator.services.lifecycle.workspace_manager.asyncio.to_thread",
            side_effect=_fake_to_thread,
        ):
            n = await mgr.reap_orphans()
        assert n == 0
        container.prepare_workspace_cleanup_intent.assert_not_awaited()
        container._delete_pvc.assert_not_awaited()
        container._delete_service.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_retains_session_agent_pvc_whose_thread_row_is_gone(self):
        mgr, container, _, _, _ = _make_manager(pods=[], thread_rows={})
        self._wire_pvcs(container, [_make_pvc("pvc-agent-s-tgone", thread_id="tgone")])
        with patch(
            "orchestrator.services.lifecycle.workspace_manager.asyncio.to_thread",
            side_effect=_fake_to_thread,
        ):
            n = await mgr.reap_orphans()
        assert n == 0
        container._delete_pvc.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_both_claims_of_one_missing_thread_remain_fail_closed(self):
        mgr, container, _, _, _ = _make_manager(pods=[], thread_rows={})
        self._wire_pvcs(
            container,
            [
                _make_pvc("pvc-ws-thread-tgone", thread_id="tgone"),
                _make_pvc("pvc-agent-s-tgone", thread_id="tgone"),
            ],
        )
        with patch(
            "orchestrator.services.lifecycle.workspace_manager.asyncio.to_thread",
            side_effect=_fake_to_thread,
        ):
            n = await mgr.reap_orphans()
        assert n == 0
        container._delete_pvc.assert_not_awaited()
        container._delete_service.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_skips_pvc_whose_thread_still_exists(self):
        """An 'ended' thread is still a row, and a row means resumable.

        This is the sweep-side twin of
        TestDeleteTerminalPvc::test_ended_thread_keeps_its_pvc_because_it_is_resumable
        — status is not even read here, existence is the whole test.
        """
        mgr, container, _, _, _ = _make_manager(
            pods=[], thread_rows={"tended": {"id": "tended", "status": "ended"}}
        )
        self._wire_pvcs(
            container, [_make_pvc("pvc-ws-thread-tended", thread_id="tended")]
        )
        with patch(
            "orchestrator.services.lifecycle.workspace_manager.asyncio.to_thread",
            side_effect=_fake_to_thread,
        ):
            n = await mgr.reap_orphans()
        assert n == 0
        container._delete_pvc.assert_not_called()
        container._delete_service.assert_not_called()

    @pytest.mark.asyncio
    async def test_skips_pvc_with_a_live_workspace_pod(self):
        """Never yank a volume out from under a running pod — the instance path
        owns that teardown."""
        pod = _make_pod(
            "ws-thread-tlive", labels={"srw/thread-id": "tlive-full-uuid-value"}
        )
        mgr, container, _, _, _ = _make_manager(pods=[pod], thread_rows={})
        self._wire_pvcs(
            container,
            [_make_pvc("pvc-ws-thread-tlive", thread_id="tlive-full-uuid-value")],
        )
        with patch(
            "orchestrator.services.lifecycle.workspace_manager.asyncio.to_thread",
            side_effect=_fake_to_thread,
        ):
            n = await mgr.reap_orphans()
        assert n == 0
        container._delete_pvc.assert_not_called()

    @pytest.mark.asyncio
    async def test_live_pod_match_survives_the_12_char_truncation(self):
        """A pod label carries the full uuid; an unlabeled claim only has the
        12 chars in its name. The live check has to compare both spellings, or
        a legacy claim would be reaped while its pod is still mounting it."""
        pod = _make_pod(
            "ws-thread-tlive", labels={"srw/thread-id": "tlive-full-uuid-value"}
        )
        mgr, container, _, _, _ = _make_manager(pods=[pod], thread_rows={})
        self._wire_pvcs(container, [_make_pvc("pvc-ws-thread-tlive-full-u")])
        with patch(
            "orchestrator.services.lifecycle.workspace_manager.asyncio.to_thread",
            side_effect=_fake_to_thread,
        ):
            n = await mgr.reap_orphans()
        assert n == 0
        container._delete_pvc.assert_not_called()

    @pytest.mark.asyncio
    async def test_db_lookup_failure_does_not_delete(self):
        """``_thread_row_exists`` → None (lookup failed) must read as "unknown",
        never as "gone". A transient DB blip that deleted every session volume
        in the namespace is the worst outcome this module can produce."""
        mgr, container, _, _, db = _make_manager(pods=[])
        db.acquire = MagicMock(side_effect=RuntimeError("db down"))
        self._wire_pvcs(container, [_make_pvc("pvc-ws-thread-terr", thread_id="terr")])
        with patch(
            "orchestrator.services.lifecycle.workspace_manager.asyncio.to_thread",
            side_effect=_fake_to_thread,
        ):
            n = await mgr.reap_orphans()
        assert n == 0
        container._delete_pvc.assert_not_called()

    @pytest.mark.asyncio
    async def test_thread_row_exists_is_three_way(self):
        mgr, _, _, _, db = _make_manager(
            thread_rows={"tlive": {"id": "tlive", "status": "ended"}}
        )
        assert await mgr._thread_row_exists("tlive") is True
        assert await mgr._thread_row_exists("tgone") is False
        db.acquire = MagicMock(side_effect=RuntimeError("db down"))
        assert await mgr._thread_row_exists("tlive") is None

    @pytest.mark.asyncio
    async def test_unlabeled_session_claim_is_not_authority_to_delete(self):
        mgr, container, _, _, _ = _make_manager(pods=[], thread_rows={})
        self._wire_pvcs(container, [_make_pvc("pvc-ws-thread-tgone")])
        with patch(
            "orchestrator.services.lifecycle.workspace_manager.asyncio.to_thread",
            side_effect=_fake_to_thread,
        ):
            n = await mgr.reap_orphans()
        assert n == 0
        container.prepare_workspace_cleanup_intent.assert_not_awaited()
        container._delete_pvc.assert_not_awaited()


def test_pod_volume_is_ephemeral_helper():
    from orchestrator.services.lifecycle.workspace_manager import (
        _pod_volume_is_ephemeral,
    )

    empty = _make_pod("w1")
    vol_e = MagicMock()
    vol_e.name = "workspace-data"
    vol_e.persistent_volume_claim = None
    vol_e.empty_dir = MagicMock()
    empty.spec.volumes = [vol_e]
    assert _pod_volume_is_ephemeral(empty) is True

    pvc = _make_pod("w2")
    vol_p = MagicMock()
    vol_p.name = "workspace-data"
    vol_p.persistent_volume_claim = MagicMock()
    pvc.spec.volumes = [vol_p]
    assert _pod_volume_is_ephemeral(pvc) is False


# =============================================================================
# snapshot / restore
# =============================================================================


class TestSnapshot:
    @pytest.mark.asyncio
    async def test_kubernetes_capture_refused_before_snapshot_service(self):
        mgr, _, _, snapshot, db = _make_manager()
        inst = Instance(
            kind="workspace",
            id="workspace-abc",
            bound_to="job-uuid-1",
            metadata={"pod_ip": "10.0.0.5"},
        )
        ref = await mgr.snapshot(inst)
        assert ref is None
        snapshot.capture_vm_snapshot.assert_not_awaited()
        db.merge_workspace_container_context.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_reaper_snapshot_still_refuses_with_the_switch_on(self, monkeypatch):
        monkeypatch.setenv("CONTAINER_IDLE_RELEASE_ENABLED", "true")
        service = _release_service()
        _, container, suspension, snapshot, db = _make_manager()
        mgr = WorkspaceInstanceManager(
            container_provisioner=container,
            suspension_service=suspension,
            snapshot_service=snapshot,
            db=db,
            idle_release=service,
        )
        inst = _waiting_job(_job_id(1))
        ref = await mgr.snapshot(inst)
        assert ref is None
        snapshot.capture_vm_snapshot.assert_not_awaited()
        db.merge_workspace_container_context.assert_not_awaited()
        service.submit.assert_not_called()

    @pytest.mark.asyncio
    async def test_returns_none_without_pod_ip(self):
        mgr, _, _, snapshot, _ = _make_manager()
        inst = Instance(kind="workspace", id="x", bound_to="job1", metadata={})
        assert await mgr.snapshot(inst) is None
        snapshot.capture_vm_snapshot.assert_not_called()

    @pytest.mark.asyncio
    async def test_returns_none_when_snapshot_unavailable(self):
        mgr, *_ = _make_manager(snapshot_available=False)
        inst = Instance(
            kind="workspace",
            id="x",
            bound_to="job1",
            metadata={"pod_ip": "10.0.0.5"},
        )
        assert await mgr.snapshot(inst) is None


class TestRestore:
    @pytest.mark.asyncio
    async def test_restore_job_workspace(self):
        mgr, _, suspension, _, _ = _make_manager()
        inst = Instance(
            kind="workspace",
            id="workspace-abc",
            metadata={
                "labels": {"srw/job-id": "job1"},
                "pod_uid": "11111111-1111-4111-8111-111111111111",
            },
        )
        await mgr.restore(inst, "job1")
        suspension.restore_workspace.assert_awaited_once_with("job1")
        suspension.restore_thread_workspace.assert_not_called()

    @pytest.mark.asyncio
    async def test_restore_thread_workspace(self):
        mgr, _, suspension, _, _ = _make_manager()
        inst = Instance(
            kind="workspace",
            id="ws-thread-xyz",
            metadata={
                "labels": {"srw/thread-id": "t1"},
                "pod_uid": "11111111-1111-4111-8111-111111111111",
            },
        )
        await mgr.restore(inst, "t1")
        suspension.restore_thread_workspace.assert_awaited_once_with("t1")
        suspension.restore_workspace.assert_not_called()


# =============================================================================
# drain / delete
# =============================================================================


class TestSignalDrainPending:
    @pytest.mark.asyncio
    async def test_is_noop(self):
        # Workspaces have no in-pod drain hook. The soft signal is a
        # no-op; drift drain happens once the bound work goes idle.
        mgr, container, suspension, snapshot, db = _make_manager()
        inst = Instance(kind="workspace", id="x", bound_to="job1", metadata={})
        await mgr.signal_drain_pending(inst)
        container.delete_workspace_with_outcome.assert_not_called()
        suspension.restore_workspace.assert_not_called()
        snapshot.capture_vm_snapshot.assert_not_called()
        db.acquire.assert_not_called()


class TestDrain:
    @pytest.mark.asyncio
    async def test_job_drain_calls_delete_workspace(self):
        mgr, container, *_ = _make_manager()
        inst = Instance(
            kind="workspace",
            id="workspace-abc",
            bound_to="job1",
            metadata={
                "labels": {"srw/job-id": "job1"},
                "pod_uid": "11111111-1111-4111-8111-111111111111",
            },
        )
        await mgr.drain(inst, grace_s=10)
        _assert_exact_workspace_delete(container, WorkspaceOwner.job("job1"))

    @pytest.mark.asyncio
    async def test_thread_drain_calls_delete_workspace_with_session_owner(self):
        mgr, container, *_ = _make_manager()
        inst = Instance(
            kind="workspace",
            id="ws-thread-xyz",
            bound_to="t1",
            metadata={
                "labels": {"srw/thread-id": "t1"},
                "pod_uid": "11111111-1111-4111-8111-111111111111",
            },
        )
        await mgr.drain(inst, grace_s=10)
        _assert_exact_workspace_delete(container, WorkspaceOwner.session("t1"))

    @pytest.mark.asyncio
    async def test_drain_skipped_without_bound(self):
        mgr, container, *_ = _make_manager()
        inst = Instance(kind="workspace", id="x", bound_to=None, metadata={})
        await mgr.drain(inst, grace_s=10)
        container.delete_workspace_with_outcome.assert_not_called()

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("state", "expected_settled"),
        [("superseded", True), ("retryable", False)],
    )
    async def test_typed_delete_preserves_successor_runtime(
        self, state: str, expected_settled: bool
    ):
        mgr, container, _, _, db = _make_manager()
        container.reconcile_workspace_cleanup_intent.return_value = (
            WorkspaceCleanupOutcome(state, 7)
        )
        inst = Instance(
            kind="workspace",
            id="workspace-abc",
            bound_to="job1",
            metadata={
                "labels": {"srw/job-id": "job1"},
                "pod_uid": "11111111-1111-4111-8111-111111111111",
                "job_status": "paused",
                "volume_ephemeral": True,
            },
        )

        assert await mgr._delete_owned(inst, grace_s=0) is expected_settled

        _assert_exact_workspace_delete(container, WorkspaceOwner.job("job1"))
        container.delete_workspace_pvc.assert_not_awaited()
        container._delete_service.assert_not_awaited()
        db.merge_workspace_container_context_if_runtime.assert_not_awaited()
        db.merge_workspace_container_context.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_settled_cleanup_projects_only_inside_atomic_intent_settlement(self):
        mgr, container, _, _, db = _make_manager()
        inst = Instance(
            kind="workspace",
            id="workspace-abc",
            bound_to="job1",
            metadata={
                "labels": {"srw/job-id": "job1"},
                "pod_uid": "11111111-1111-4111-8111-111111111111",
                "job_status": "paused",
                "volume_ephemeral": True,
            },
        )

        assert await mgr._delete_owned(inst, grace_s=0) is True

        _assert_exact_workspace_delete(container, WorkspaceOwner.job("job1"))
        db.merge_workspace_container_context_if_runtime.assert_not_awaited()
        db.merge_workspace_container_context.assert_not_awaited()


class TestDeleteNoopWhenK8sUnavailable:
    @pytest.mark.asyncio
    async def test_noop(self):
        mgr, container, *_ = _make_manager(k8s_available=False)
        inst = Instance(
            kind="workspace",
            id="x",
            bound_to="job1",
            metadata={"labels": {"srw/job-id": "job1"}},
        )
        await mgr.delete(inst, grace_s=10)
        container.delete_workspace_with_outcome.assert_not_called()


class TestReconcileIdleWaits:
    _JOB_A = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"
    _JOB_B = "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb"
    _TARGET = (
        "orchestrator.services.lifecycle.workspace_manager."
        "reconcile_container_job_wait_on_conn"
    )
    _LOGGER = "orchestrator.services.lifecycle.workspace_manager"

    @staticmethod
    def _inst(bound_to, labels, **metadata):
        return Instance(
            kind="workspace",
            id=f"pod-{bound_to}",
            bound_to=bound_to,
            metadata={"labels": labels, **metadata},
        )

    @staticmethod
    def _holders(mgr, *job_ids):
        """The jobs the episode-holder query returns; returns the connection."""
        conn = mgr._db.acquire.return_value.__aenter__.return_value
        conn.fetch = AsyncMock(return_value=[{"id": UUID(j)} for j in job_ids])
        return conn

    @pytest.mark.asyncio
    async def test_switch_off_touches_no_row(self, monkeypatch):
        monkeypatch.delenv("CONTAINER_IDLE_RELEASE_ENABLED", raising=False)
        mgr, *_ = _make_manager()
        conn = self._holders(mgr)
        recorder = AsyncMock(return_value="entered")
        with patch(self._TARGET, recorder):
            result = await mgr.reconcile_idle_waits(
                [self._inst(self._JOB_A, {"srw/job-id": self._JOB_A})]
            )
        # One query for the jobs that hold an episode, and nothing else.
        assert conn.fetch.await_count == 1
        assert "workspace_idle_episode" in conn.fetch.await_args.args[0]
        mgr._db.acquire.assert_called_once()
        conn.transaction.assert_not_called()
        recorder.assert_not_called()
        assert result == {"entered": 0, "rebound": 0, "exited": 0}

    @pytest.mark.asyncio
    async def test_switch_off_ends_the_episodes_of_unlisted_jobs(self, monkeypatch):
        monkeypatch.delenv("CONTAINER_IDLE_RELEASE_ENABLED", raising=False)
        mgr, *_ = _make_manager()
        self._holders(mgr, self._JOB_B)
        recorder = AsyncMock(return_value="exited")
        with patch(self._TARGET, recorder):
            result = await mgr.reconcile_idle_waits(
                [self._inst(self._JOB_A, {"srw/job-id": self._JOB_A})]
            )
        assert [str(c.kwargs["job_id"]) for c in recorder.await_args_list] == [
            self._JOB_B
        ]
        assert result == {"entered": 0, "rebound": 0, "exited": 1}

    @pytest.mark.asyncio
    async def test_each_job_is_reconciled_once_under_a_lock_timeout(self, monkeypatch):
        monkeypatch.setenv("CONTAINER_IDLE_RELEASE_ENABLED", "true")
        mgr, *_ = _make_manager()
        conn = self._holders(mgr, self._JOB_A, self._JOB_B)
        steps = []
        conn.execute = AsyncMock(side_effect=lambda sql: steps.append(sql))
        recorder = AsyncMock(
            side_effect=lambda _conn, *, job_id: steps.append(str(job_id)) or "kept"
        )
        with patch(self._TARGET, recorder):
            result = await mgr.reconcile_idle_waits(
                [self._inst(self._JOB_A, {"srw/job-id": self._JOB_A})]
            )
        timeout = "SET LOCAL lock_timeout = '2s'"
        assert steps == [timeout, self._JOB_A, timeout, self._JOB_B]
        assert result == {"entered": 0, "rebound": 0, "exited": 0}

    @pytest.mark.asyncio
    async def test_a_workspace_with_a_volume_is_reconciled_too(self, monkeypatch):
        monkeypatch.setenv("CONTAINER_IDLE_RELEASE_ENABLED", "true")
        mgr, *_ = _make_manager()
        self._holders(mgr)
        recorder = AsyncMock(return_value="entered")
        with patch(self._TARGET, recorder):
            result = await mgr.reconcile_idle_waits(
                [
                    self._inst(
                        self._JOB_A,
                        {"srw/job-id": self._JOB_A},
                        volume_ephemeral=False,
                    ),
                    self._inst(
                        self._JOB_B,
                        {"srw/job-id": self._JOB_B},
                        volume_ephemeral=True,
                    ),
                ]
            )
        assert [str(c.kwargs["job_id"]) for c in recorder.await_args_list] == [
            self._JOB_A,
            self._JOB_B,
        ]
        assert result == {"entered": 2, "rebound": 0, "exited": 0}

    @pytest.mark.asyncio
    async def test_only_bound_job_workspaces_are_considered(self, monkeypatch):
        monkeypatch.setenv("CONTAINER_IDLE_RELEASE_ENABLED", "true")
        mgr, *_ = _make_manager()
        self._holders(mgr)
        recorder = AsyncMock(return_value="kept")
        instances = [
            self._inst(self._JOB_A, {"srw/job-id": self._JOB_A}),
            self._inst(
                self._JOB_B,
                {"srw/thread-id": self._JOB_B},
                execution_lane="stateless",
            ),
            self._inst(
                "cccccccc-cccc-4ccc-8ccc-cccccccccccc",
                {"srw/job-id": "cccccccc-cccc-4ccc-8ccc-cccccccccccc"},
                bound_row_missing=True,
            ),
            self._inst(
                "dddddddd-dddd-4ddd-8ddd-dddddddddddd",
                {"srw/thread-id": "dddddddd-dddd-4ddd-8ddd-dddddddddddd"},
                execution_lane="pinned",
            ),
            self._inst("not-a-uuid", {"srw/job-id": "not-a-uuid"}),
        ]
        with patch(self._TARGET, recorder):
            result = await mgr.reconcile_idle_waits(instances)
        assert recorder.await_count == 1
        assert str(recorder.await_args.kwargs["job_id"]) == self._JOB_A
        assert result == {"entered": 0, "rebound": 0, "exited": 0}

    @pytest.mark.asyncio
    async def test_one_failure_does_not_stop_the_rest(self, monkeypatch):
        monkeypatch.setenv("CONTAINER_IDLE_RELEASE_ENABLED", "true")
        mgr, *_ = _make_manager()
        self._holders(mgr)
        recorder = AsyncMock(side_effect=[RuntimeError("boom"), "entered"])
        with patch(self._TARGET, recorder):
            result = await mgr.reconcile_idle_waits(
                [
                    self._inst(self._JOB_A, {"srw/job-id": self._JOB_A}),
                    self._inst(self._JOB_B, {"srw/job-id": self._JOB_B}),
                ]
            )
        assert recorder.await_count == 2
        assert result == {"entered": 1, "rebound": 0, "exited": 0}

    @pytest.mark.asyncio
    async def test_a_locked_job_is_left_for_the_next_tick(self, monkeypatch, caplog):
        monkeypatch.setenv("CONTAINER_IDLE_RELEASE_ENABLED", "true")
        mgr, *_ = _make_manager()
        self._holders(mgr)
        recorder = AsyncMock(
            side_effect=[
                asyncpg.exceptions.LockNotAvailableError("lock timeout"),
                "entered",
            ]
        )
        caplog.set_level(logging.INFO, logger=self._LOGGER)
        with patch(self._TARGET, recorder):
            result = await mgr.reconcile_idle_waits(
                [
                    self._inst(self._JOB_A, {"srw/job-id": self._JOB_A}),
                    self._inst(self._JOB_B, {"srw/job-id": self._JOB_B}),
                ]
            )
        assert recorder.await_count == 2
        assert result == {"entered": 1, "rebound": 0, "exited": 0}
        records = [r for r in caplog.records if r.name == self._LOGGER]
        assert [(r.levelno, r.exc_info) for r in records] == [(logging.INFO, None)]
        assert self._JOB_A in records[0].getMessage()


# =============================================================================
# The lifecycle tick feeds the container idle release
# =============================================================================


def _job_id(n: int) -> str:
    return f"{n:08x}-0000-4000-8000-000000000000"


def _waiting_job(job_id: str, **overrides) -> Instance:
    """A job workspace on an emptyDir as ``list_instances`` reports it."""

    metadata = {
        "pod_phase": "Running",
        "labels": {"srw/job-id": job_id},
        "volume_ephemeral": True,
        "pod_age_s": 7200.0,
        "pod_uid": "11111111-1111-4111-8111-111111111111",
        "job_status": "pending_review",
        "job_updated_at": datetime.now(timezone.utc) - timedelta(hours=2),
        "workspace_status": "ready",
        "pod_ip": "10.0.0.7",
        "snapshot_attempts": 0,
        "snapshot_status": None,
        "job_assigned_agent": False,
        "creation_unsettled": False,
        "ide_status": None,
        "has_live_shared_child": False,
    }
    metadata.update(overrides)
    return Instance(
        kind="workspace",
        id=f"workspace-{job_id[:12]}",
        bound_to=job_id,
        metadata=metadata,
    )


def _release_service(accepted=True) -> MagicMock:
    from orchestrator.services.container_idle_release import (
        ContainerIdleReleaseService,
    )

    service = MagicMock(spec=ContainerIdleReleaseService)
    if isinstance(accepted, list):
        service.submit = MagicMock(side_effect=accepted)
    else:
        service.submit = MagicMock(return_value=accepted)
    return service


def _manager_with(service, *, snapshot_available: bool = True, **kwargs):
    """A manager over ``_make_manager``'s fakes, built with ``idle_release``."""

    _, container, suspension, snapshot, db = _make_manager(
        snapshot_available=snapshot_available
    )
    return (
        WorkspaceInstanceManager(
            container_provisioner=container,
            suspension_service=suspension,
            snapshot_service=snapshot,
            db=db,
            idle_release=service,
            **kwargs,
        ),
        db,
    )


def _reap_table() -> list[tuple[str, Instance, bool]]:
    """Job workspaces waiting, running and finished, with and without a volume,
    dirty and clean, plus a Session's workspace and an orphan.

    Each row carries the answer ``is_reapable`` gave before Task 7 (the code at
    104e01161), with ``WORKSPACE_IDLE_POD_RELEASE_SECONDS=60``, the default
    paused grace and an orphan grace of 900 s. "Address" is the job row's
    ``pod_ip``; a job without a volume and with an address is always dirty.
    """

    rows: list[tuple[str, Instance, bool]] = []

    def job(label: str, expected: bool, **overrides) -> None:
        rows.append(
            (label, _waiting_job(_job_id(len(rows) + 1), **overrides), expected)
        )

    for status in ("pending_review", "waiting_for_reply", "paused"):
        job(f"{status}, no volume, address (dirty)", False, job_status=status)
        job(f"{status}, no volume, no address", True, job_status=status, pod_ip=None)
        job(
            f"{status}, volume, address (clean: its Pod is released)",
            True,
            job_status=status,
            volume_ephemeral=False,
        )
    job(
        "paused within the grace",
        False,
        job_status="paused",
        pod_ip=None,
        job_updated_at=datetime.now(timezone.utc),
    )
    job("reviewing, no volume, address (dirty)", False, job_status="reviewing")
    job("reviewing, no volume, no address", True, job_status="reviewing", pod_ip=None)
    job(
        "reviewing, volume, address (dirty)",
        False,
        job_status="reviewing",
        volume_ephemeral=False,
    )
    job(
        "processing, no volume, no address", False, job_status="processing", pod_ip=None
    )
    job("processing, volume", False, job_status="processing", volume_ephemeral=False)
    job(
        "completed, no volume, address, snapshot (clean)",
        True,
        job_status="completed",
        snapshot_status="available",
    )
    job("completed, no volume, address (dirty)", False, job_status="completed")
    job("completed, no volume, no address", True, job_status="completed", pod_ip=None)
    job(
        "completed, volume, address (dirty)",
        False,
        job_status="completed",
        volume_ephemeral=False,
    )
    job(
        "cancelled, no volume, address, snapshot (clean)",
        True,
        job_status="cancelled",
        snapshot_status="available",
    )
    job(
        "waiting with a live shared child",
        False,
        pod_ip=None,
        has_live_shared_child=True,
    )
    job("aged orphan", True, bound_row_missing=True, pod_age_s=86400.0)
    thread_id = _job_id(len(rows) + 1)
    rows.append(
        (
            "ended Session",
            Instance(
                kind="workspace",
                id=f"workspace-{thread_id[:12]}",
                bound_to=thread_id,
                metadata={
                    "labels": {"srw/thread-id": thread_id},
                    "thread_status": "ended",
                    "execution_lane": "pinned",
                    "volume_ephemeral": True,
                    "total_turns": 0,
                },
            ),
            True,
        )
    )
    return rows


class TestIdleReleaseQueue:
    _PREFILTER = (
        "orchestrator.services.lifecycle.workspace_manager.due_idle_release_job_ids"
    )
    _LOGGER = "orchestrator.services.lifecycle.workspace_manager"

    @pytest.fixture(autouse=True)
    def _settings(self, monkeypatch):
        monkeypatch.setenv("CONTAINER_IDLE_RELEASE_ENABLED", "true")
        monkeypatch.setenv("CONTAINER_IDLE_RELEASE_MAX_PER_TICK", "3")
        monkeypatch.setenv("CONTAINER_IDLE_RELEASE_WAIT_MINUTES", "7")

    @staticmethod
    def _submitted(service) -> list[str]:
        return [c.args[0] for c in service.submit.call_args_list]

    @pytest.mark.asyncio
    async def test_switch_off_starts_no_release(self, monkeypatch):
        monkeypatch.delenv("CONTAINER_IDLE_RELEASE_ENABLED")
        service = _release_service()
        mgr, db = _manager_with(service)
        base, _ = _manager_with(None)
        instances = [_waiting_job(_job_id(n)) for n in range(1, 4)]
        instances.append(_waiting_job(_job_id(4), pod_ip=None))
        prefilter = AsyncMock(return_value=[i.bound_to for i in instances])
        with patch(self._PREFILTER, prefilter):
            assert await mgr.queue_idle_releases(instances) == 0
        prefilter.assert_not_awaited()
        db.acquire.assert_not_called()
        service.submit.assert_not_called()
        answers = [await mgr.is_reapable(i) for i in instances]
        assert answers == [await base.is_reapable(i) for i in instances]
        assert answers == [False, False, False, True]

    @pytest.mark.asyncio
    async def test_tick_queues_at_most_the_per_tick_bound(self):
        service = _release_service()
        mgr, _ = _manager_with(service)
        instances = [_waiting_job(_job_id(n)) for n in range(1, 11)]
        ids = [i.bound_to for i in instances]
        with patch(self._PREFILTER, AsyncMock(return_value=ids)):
            assert await mgr.queue_idle_releases(instances) == 3
        assert self._submitted(service) == ids[:3]

    @pytest.mark.asyncio
    async def test_only_due_jobs_get_a_turn(self):
        service = _release_service()
        mgr, db = _manager_with(service)
        instances = [_waiting_job(_job_id(n)) for n in range(1, 11)]
        ids = [i.bound_to for i in instances]
        prefilter = AsyncMock(return_value=[ids[9], ids[8]])
        with patch(self._PREFILTER, prefilter):
            assert await mgr.queue_idle_releases(instances) == 2
        assert self._submitted(service) == [ids[9], ids[8]]
        prefilter.assert_awaited_once_with(
            db, job_ids=ids, wait_seconds=7 * 60, unfinished={}
        )

    @pytest.mark.asyncio
    async def test_a_failing_pre_filter_queues_nothing(self, caplog):
        service = _release_service()
        mgr, _ = _manager_with(service)
        instances = [_waiting_job(_job_id(n)) for n in range(1, 4)]
        caplog.set_level(logging.WARNING, logger=self._LOGGER)
        with patch(self._PREFILTER, AsyncMock(side_effect=RuntimeError("db away"))):
            assert await mgr.queue_idle_releases(instances) == 0
        service.submit.assert_not_called()
        records = [r for r in caplog.records if r.name == self._LOGGER]
        assert len(records) == 1 and records[0].exc_info is not None

    @pytest.mark.asyncio
    async def test_a_refused_submission_does_not_use_up_the_bound(self):
        service = _release_service([False, False, True, True, True, True])
        mgr, _ = _manager_with(service)
        instances = [_waiting_job(_job_id(n)) for n in range(1, 11)]
        ids = [i.bound_to for i in instances]
        with patch(self._PREFILTER, AsyncMock(return_value=ids)):
            assert await mgr.queue_idle_releases(instances) == 3
        assert self._submitted(service) == ids[:5]

    @pytest.mark.asyncio
    async def test_a_raising_submission_is_logged_once_and_never_raises(self, caplog):
        service = _release_service()
        service.submit = MagicMock(side_effect=[True, RuntimeError("broken")])
        mgr, _ = _manager_with(service)
        instances = [_waiting_job(_job_id(n)) for n in range(1, 6)]
        ids = [i.bound_to for i in instances]
        caplog.set_level(logging.WARNING, logger=self._LOGGER)
        with patch(self._PREFILTER, AsyncMock(return_value=ids)):
            assert await mgr.queue_idle_releases(instances) == 1
        assert self._submitted(service) == ids[:2]
        records = [r for r in caplog.records if r.name == self._LOGGER]
        assert len(records) == 1 and records[0].exc_info is not None

    @pytest.mark.asyncio
    async def test_what_is_not_a_candidate(self):
        service = _release_service()
        mgr, db = _manager_with(service)
        thread_id = _job_id(1)
        excluded = [
            Instance(
                kind="workspace",
                id=f"workspace-{thread_id[:12]}",
                bound_to=thread_id,
                metadata={
                    "labels": {"srw/thread-id": thread_id},
                    "thread_status": "ended",
                    "execution_lane": "pinned",
                    "volume_ephemeral": True,
                    "pod_ip": "10.0.0.7",
                },
            ),
            _waiting_job(_job_id(3), job_status="reviewing"),
            _waiting_job(_job_id(4), has_live_shared_child=True),
            _waiting_job(_job_id(5), pod_ip=None),
            _waiting_job(_job_id(6), job_status="completed"),
            # A release record left on an ended job is not a pending release.
            _waiting_job(_job_id(7), job_status="cancelled"),
            _waiting_job(_job_id(8), job_status="processing"),
            _waiting_job(_job_id(9), completion_lifecycle_deferred=True),
            _waiting_job(_job_id(10), bound_row_missing=True),
        ]
        prefilter = AsyncMock(side_effect=lambda _db, *, job_ids, **_: job_ids)
        with patch(self._PREFILTER, prefilter):
            # No candidate: no query.
            assert await mgr.queue_idle_releases(excluded) == 0
            prefilter.assert_not_awaited()
            db.acquire.assert_not_called()
            service.submit.assert_not_called()

            waiting = [
                _waiting_job(_job_id(11), job_status="pending_review"),
                _waiting_job(_job_id(12), job_status="waiting_for_reply"),
                _waiting_job(_job_id(13), job_status="paused"),
            ]
            assert await mgr.queue_idle_releases([*excluded, *waiting]) == 3
        assert prefilter.await_args.kwargs["job_ids"] == [i.bound_to for i in waiting]
        assert self._submitted(service) == [i.bound_to for i in waiting]

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "phase", ["Failed", "Unknown", "Succeeded", "Pending", None]
    )
    async def test_a_pod_that_is_not_running_is_not_a_candidate(self, phase):
        service = _release_service()
        mgr, db = _manager_with(service)
        prefilter = AsyncMock(side_effect=lambda _db, *, job_ids, **_: job_ids)
        not_running = _waiting_job(_job_id(1), pod_phase=phase)
        with patch(self._PREFILTER, prefilter):
            assert await mgr.queue_idle_releases([not_running]) == 0
            prefilter.assert_not_awaited()
            db.acquire.assert_not_called()
            running = _waiting_job(_job_id(2))
            assert await mgr.queue_idle_releases([not_running, running]) == 1
        assert prefilter.await_args.kwargs["job_ids"] == [running.bound_to]
        assert self._submitted(service) == [running.bound_to]

    @pytest.mark.asyncio
    async def test_a_pod_under_restore_is_not_offered_to_the_idle_release(self):
        service = _release_service()
        mgr, db = _manager_with(service)
        prefilter = AsyncMock(side_effect=lambda _db, *, job_ids, **_: job_ids)
        under_restore = _waiting_job(_job_id(1), restore_required=True)
        with patch(self._PREFILTER, prefilter):
            queued = await mgr.queue_idle_releases([under_restore])
        prefilter.assert_not_awaited()
        db.acquire.assert_not_called()
        service.submit.assert_not_called()
        assert queued == 0

    @pytest.mark.asyncio
    async def test_pods_under_restore_do_not_take_the_ticks_slots(self):
        service = _release_service()
        mgr, _ = _manager_with(service)
        prefilter = AsyncMock(side_effect=lambda _db, *, job_ids, **_: job_ids)
        under_restore = [
            _waiting_job(_job_id(n), restore_required=True) for n in range(1, 4)
        ]
        restored = _waiting_job(_job_id(4))
        with patch(self._PREFILTER, prefilter):
            queued = await mgr.queue_idle_releases([*under_restore, restored])
        assert prefilter.await_args.kwargs["job_ids"] == [restored.bound_to]
        assert self._submitted(service) == [restored.bound_to]
        assert queued == 1

    @pytest.mark.asyncio
    async def test_no_snapshot_store_queues_nothing(self):
        service = _release_service()
        mgr, db = _manager_with(service, snapshot_available=False)
        instances = [_waiting_job(_job_id(n)) for n in range(1, 4)]
        prefilter = AsyncMock(return_value=[i.bound_to for i in instances])
        with patch(self._PREFILTER, prefilter):
            assert await mgr.queue_idle_releases(instances) == 0
        prefilter.assert_not_awaited()
        db.acquire.assert_not_called()
        service.submit.assert_not_called()

    @pytest.mark.asyncio
    async def test_no_snapshot_store_still_offers_the_jobs_on_a_volume(self):
        service = _release_service()
        mgr, _ = _manager_with(service, snapshot_available=False)
        without = _waiting_job(_job_id(1))
        on_a_volume = _waiting_job(
            _job_id(2),
            volume_ephemeral=False,
            wait_kind="human_review",
            release_can_take=True,
        )
        prefilter = AsyncMock(side_effect=lambda _db, *, job_ids, **_: job_ids)
        with patch(self._PREFILTER, prefilter):
            assert await mgr.queue_idle_releases([without, on_a_volume]) == 1
        assert prefilter.await_args.kwargs["job_ids"] == [on_a_volume.bound_to]
        assert self._submitted(service) == [on_a_volume.bound_to]

    @pytest.mark.asyncio
    async def test_a_job_left_out_because_of_its_child_is_said_once(self, caplog):
        service = _release_service()
        mgr, db = _manager_with(service)
        caplog.set_level(logging.INFO, logger=self._LOGGER)
        prefilter = AsyncMock(side_effect=lambda _db, *, job_ids, **_: job_ids)

        def lines():
            return [
                r.getMessage()
                for r in caplog.records
                if r.name == self._LOGGER and "shared_child" in r.getMessage()
            ]

        with_child = _waiting_job(_job_id(1), has_live_shared_child=True)
        with patch(self._PREFILTER, prefilter):
            for _ in range(3):
                assert await mgr.queue_idle_releases([with_child]) == 0
            prefilter.assert_not_awaited()
            db.acquire.assert_not_called()
            assert lines() == [
                f"Idle release of job {with_child.bound_to}: skipped (shared_child)"
            ]

            # Its child ended, and a later one runs: that is said again.
            assert await mgr.queue_idle_releases([_waiting_job(_job_id(1))]) == 1
            assert await mgr.queue_idle_releases([with_child]) == 0
        assert len(lines()) == 2

    @pytest.mark.asyncio
    async def test_unfinished_work_without_a_turn_is_said_once(self, caplog):
        """Three releases that wait for their Pod take the three turns."""
        service = _release_service()
        mgr, _ = _manager_with(service)
        caplog.set_level(logging.INFO, logger=self._LOGGER)
        instances = [_waiting_job(_job_id(n)) for n in range(1, 6)]
        *settling, first, second = [i.bound_to for i in instances]
        work = {first: "command", second: "worker_batch"}

        async def due(_db, *, job_ids, unfinished, **_):
            unfinished.update(work)
            return job_ids

        def lines():
            return [
                r.getMessage()
                for r in caplog.records
                if r.name == self._LOGGER and "completion_open" in r.getMessage()
            ]

        said = [
            f"Idle release of job {first}: skipped (completion_open), "
            "unfinished work without a turn: command",
            f"Idle release of job {second}: skipped (completion_open), "
            "unfinished work without a turn: worker_batch",
        ]
        with patch(self._PREFILTER, due):
            for _ in range(3):
                assert await mgr.queue_idle_releases(instances) == 3
            assert self._submitted(service) == settling * 3
            assert lines() == said

            # One Pod went. The turn it left names the first job itself, and
            # the second stays said, also when the Pod count goes up again.
            assert await mgr.queue_idle_releases(instances[1:]) == 3
            assert self._submitted(service)[-1] == first
            assert await mgr.queue_idle_releases(instances) == 3
            assert lines() == said

            # The second job's work was finished, and later it has some again.
            del work[second]
            assert await mgr.queue_idle_releases(instances) == 3
            work[second] = "command"
            assert await mgr.queue_idle_releases(instances) == 3
        assert lines() == [*said, said[1].replace("worker_batch", "command")]

    @pytest.mark.asyncio
    async def test_a_live_talk_without_a_turn_has_its_own_reason(self, caplog):
        mgr, _ = _manager_with(_release_service())
        caplog.set_level(logging.INFO, logger=self._LOGGER)
        instances = [_waiting_job(_job_id(n)) for n in range(1, 5)]
        talking = instances[-1].bound_to

        async def due(_db, *, job_ids, unfinished, **_):
            unfinished[talking] = "live_talk"
            return job_ids

        with patch(self._PREFILTER, due):
            assert await mgr.queue_idle_releases(instances) == 3
        assert f"Idle release of job {talking}: skipped (live_talk)" in caplog.text

    @pytest.mark.asyncio
    async def test_unfinished_work_with_a_turn_is_left_to_the_turn(self, caplog):
        service = _release_service()
        mgr, _ = _manager_with(service)
        caplog.set_level(logging.INFO, logger=self._LOGGER)
        instances = [_waiting_job(_job_id(n)) for n in range(1, 4)]

        async def due(_db, *, job_ids, unfinished, **_):
            unfinished[job_ids[-1]] = "command"
            return job_ids

        with patch(self._PREFILTER, due):
            assert await mgr.queue_idle_releases(instances) == 3
        assert not [r for r in caplog.records if "completion_open" in r.getMessage()]

    @pytest.mark.asyncio
    async def test_no_service_queues_nothing_with_the_switch_on(self):
        mgr, db = _manager_with(None)
        instances = [_waiting_job(_job_id(n)) for n in range(1, 4)]
        prefilter = AsyncMock(return_value=[i.bound_to for i in instances])
        with patch(self._PREFILTER, prefilter):
            assert await mgr.queue_idle_releases(instances) == 0
        prefilter.assert_not_awaited()
        db.acquire.assert_not_called()

    @pytest.mark.asyncio
    @pytest.mark.parametrize("status", ["pending_review", "waiting_for_reply"])
    async def test_the_old_reap_leaves_owned_instances_alone(self, monkeypatch, status):
        # Without an address the reaper does not ask whether the workspace is
        # dirty: before the release it took this one (and then only counted
        # snapshot attempts, as it cannot save it).
        mgr, _ = _manager_with(_release_service())
        inst = _waiting_job(_job_id(1), job_status=status, pod_ip=None)
        assert await mgr.is_reapable(inst) is False
        monkeypatch.delenv("CONTAINER_IDLE_RELEASE_ENABLED")
        assert await mgr.is_reapable(inst) is True

    @pytest.mark.asyncio
    async def test_an_owned_waiting_job_without_an_address_is_no_longer_reaped(
        self, monkeypatch
    ):
        inst = _waiting_job(
            _job_id(1),
            job_status="paused",
            pod_ip=None,
            job_updated_at=datetime.now(timezone.utc) - timedelta(hours=2),
        )
        with_service, _ = _manager_with(_release_service())
        without, _ = _manager_with(None)
        assert await without.is_reapable(inst) is True
        assert await with_service.is_reapable(inst) is False
        monkeypatch.delenv("CONTAINER_IDLE_RELEASE_ENABLED")
        assert await without.is_reapable(inst) is True
        assert await with_service.is_reapable(inst) is True

    @pytest.mark.asyncio
    async def test_finished_and_volume_backed_instances_are_still_reaped(
        self, monkeypatch
    ):
        monkeypatch.setenv("WORKSPACE_IDLE_POD_RELEASE_SECONDS", "60")
        mgr, _ = _manager_with(_release_service())
        base, _ = _manager_with(None)
        finished = _waiting_job(
            _job_id(1), job_status="completed", snapshot_status="available"
        )
        with_volume = _waiting_job(
            _job_id(2), job_status="pending_review", volume_ephemeral=False
        )
        for inst in (finished, with_volume):
            assert await base.is_reapable(inst) is True
            assert await mgr.is_reapable(inst) is True

    @pytest.mark.asyncio
    async def test_switch_off_changes_no_reap_answer(self, monkeypatch):
        """Without a service, or with the switch off, every answer is the one
        ``is_reapable`` gave before Task 7 (the literals in ``_reap_table``)."""
        monkeypatch.setenv("WORKSPACE_IDLE_POD_RELEASE_SECONDS", "60")
        monkeypatch.setenv("WORKSPACE_ORPHAN_GRACE_SECONDS", "900")
        monkeypatch.delenv("WORKSPACE_PAUSED_REAP_GRACE_S", raising=False)
        monkeypatch.delenv("WORKSPACE_IDLE_TIMEOUT", raising=False)
        rows = _reap_table()
        expected = [(label, answer) for label, _, answer in rows]
        _, container, suspension, snapshot, db = _make_manager()
        constructed_without_the_keyword = WorkspaceInstanceManager(
            container_provisioner=container,
            suspension_service=suspension,
            snapshot_service=snapshot,
            db=db,
        )
        without, _ = _manager_with(None)
        with_service, _ = _manager_with(_release_service())

        async def answers(mgr):
            return [(label, await mgr.is_reapable(inst)) for label, inst, _ in rows]

        monkeypatch.delenv("CONTAINER_IDLE_RELEASE_ENABLED")
        assert await answers(constructed_without_the_keyword) == expected
        assert await answers(without) == expected
        assert await answers(with_service) == expected
        monkeypatch.setenv("CONTAINER_IDLE_RELEASE_ENABLED", "true")
        assert await answers(constructed_without_the_keyword) == expected
        assert await answers(without) == expected
        # With the switch on and a service, only the unfinished workspaces
        # without a volume that the reaper took for lack of an address change.
        changed = [
            label
            for (label, answer), (_, now) in zip(expected, await answers(with_service))
            if answer != now
        ]
        assert changed == [
            "pending_review, no volume, no address",
            "waiting_for_reply, no volume, no address",
            "paused, no volume, no address",
            "reviewing, no volume, no address",
        ]

    def _warnings(self, caplog) -> list[logging.LogRecord]:
        return [
            r
            for r in caplog.records
            if r.name == self._LOGGER and r.levelno == logging.WARNING
        ]

    @pytest.mark.asyncio
    async def test_an_owned_waiting_workspace_without_an_address_is_reported_once(
        self, caplog
    ):
        service = _release_service()
        mgr, db = _manager_with(service)
        inst = _waiting_job(
            _job_id(1), pod_ip=None, pod_phase="Pending", pod_age_s=421.0
        )
        prefilter = AsyncMock(side_effect=lambda _db, *, job_ids, **_: job_ids)
        caplog.set_level(logging.WARNING, logger=self._LOGGER)
        with patch(self._PREFILTER, prefilter):
            assert await mgr.queue_idle_releases([inst]) == 0
            assert await mgr.queue_idle_releases([inst]) == 0
        service.submit.assert_not_called()
        prefilter.assert_not_awaited()
        db.acquire.assert_not_called()
        records = self._warnings(caplog)
        assert [r.getMessage() for r in records] == [
            f"Idle release: job {inst.bound_to} waits with workspace Pod {inst.id} "
            "that has no address (phase Pending); it is neither released nor reaped"
        ]

    @pytest.mark.asyncio
    async def test_a_running_pod_without_an_address_is_reported(self, caplog):
        service = _release_service()
        mgr, _ = _manager_with(service)
        inst = _waiting_job(
            _job_id(1), pod_ip=None, pod_phase="Running", pod_age_s=421.0
        )
        caplog.set_level(logging.WARNING, logger=self._LOGGER)
        assert await mgr.queue_idle_releases([inst]) == 0
        assert [r.getMessage() for r in self._warnings(caplog)] == [
            f"Idle release: job {inst.bound_to} waits with workspace Pod {inst.id} "
            "that has no address (phase Running); it is neither released nor reaped"
        ]

    @pytest.mark.asyncio
    @pytest.mark.parametrize("pod_phase", ["Failed", "Unknown", "Succeeded"])
    async def test_a_pod_the_unhealthy_delete_removes_is_not_reported(
        self, caplog, pod_phase
    ):
        service = _release_service()
        mgr, _ = _manager_with(service)
        inst = _waiting_job(
            _job_id(1), pod_ip=None, pod_phase=pod_phase, pod_age_s=421.0
        )
        caplog.set_level(logging.WARNING, logger=self._LOGGER)
        assert await mgr.queue_idle_releases([inst]) == 0
        service.submit.assert_not_called()
        assert self._warnings(caplog) == []

    @pytest.mark.asyncio
    async def test_a_later_pod_of_the_same_job_is_reported_again(self, caplog):
        """The Pod's name repeats for every Pod of the job; its UID does not."""
        service = _release_service()
        mgr, _ = _manager_with(service)
        first = _waiting_job(
            _job_id(1), pod_ip=None, pod_phase="Pending", pod_age_s=421.0
        )
        later = _waiting_job(
            _job_id(1),
            pod_ip=None,
            pod_phase="Pending",
            pod_age_s=421.0,
            pod_uid="22222222-2222-4222-8222-222222222222",
        )
        assert first.id == later.id
        caplog.set_level(logging.WARNING, logger=self._LOGGER)
        assert await mgr.queue_idle_releases([first]) == 0
        assert await mgr.queue_idle_releases([first]) == 0
        assert await mgr.queue_idle_releases([later]) == 0
        assert len(self._warnings(caplog)) == 2

    @pytest.mark.asyncio
    @pytest.mark.parametrize("pod_age_s", [419.0, None])
    async def test_a_young_pod_without_an_address_is_not_reported(
        self, caplog, pod_age_s
    ):
        service = _release_service()
        mgr, _ = _manager_with(service)
        inst = _waiting_job(
            _job_id(1), pod_ip=None, pod_phase="Pending", pod_age_s=pod_age_s
        )
        caplog.set_level(logging.WARNING, logger=self._LOGGER)
        assert await mgr.queue_idle_releases([inst]) == 0
        service.submit.assert_not_called()
        assert self._warnings(caplog) == []

    @pytest.mark.asyncio
    async def test_switch_off_reports_nothing(self, caplog, monkeypatch):
        monkeypatch.delenv("CONTAINER_IDLE_RELEASE_ENABLED")
        service = _release_service()
        mgr, _ = _manager_with(service)
        inst = _waiting_job(
            _job_id(1), pod_ip=None, pod_phase="Pending", pod_age_s=421.0
        )
        caplog.set_level(logging.WARNING, logger=self._LOGGER)
        assert await mgr.queue_idle_releases([inst]) == 0
        service.submit.assert_not_called()
        assert self._warnings(caplog) == []

    @pytest.mark.asyncio
    async def test_a_pod_under_restore_without_an_address_is_not_reported(self, caplog):
        # Its restore is continue_restores' work, with its own attempt limit
        # and hold.
        service = _release_service()
        mgr, _ = _manager_with(service)
        inst = _waiting_job(
            _job_id(1),
            pod_ip=None,
            pod_phase="Pending",
            pod_age_s=421.0,
            restore_required=True,
        )
        caplog.set_level(logging.WARNING, logger=self._LOGGER)
        assert await mgr.queue_idle_releases([inst]) == 0
        service.submit.assert_not_called()
        assert self._warnings(caplog) == []


# =============================================================================
# A Pod whose restore marker is set holds only part of the home
# =============================================================================


class TestRestoringWorkspace:
    @pytest.mark.asyncio
    @pytest.mark.parametrize("switch", ["off", "on"])
    @pytest.mark.parametrize("status", ["paused", "pending_review", "processing"])
    async def test_a_restoring_workspace_is_not_reapable(
        self, monkeypatch, switch, status
    ):
        if switch == "on":
            monkeypatch.setenv("CONTAINER_IDLE_RELEASE_ENABLED", "true")
        else:
            monkeypatch.delenv("CONTAINER_IDLE_RELEASE_ENABLED", raising=False)
        # Without an address the reaper never asks whether the Pod is dirty:
        # only the marker keeps this one.
        restoring = _waiting_job(
            _job_id(1),
            job_status=status,
            workspace_status="ready",
            restore_required=True,
            pod_ip=None,
        )
        restored = _waiting_job(
            _job_id(2),
            job_status=status,
            workspace_status="ready",
            restore_required=False,
            pod_ip=None,
        )
        for mgr, _ in (_manager_with(None), _manager_with(_release_service())):
            assert await mgr.is_reapable(restoring) is False
            if status != "processing" and not (
                switch == "on" and mgr._idle_release is not None
            ):
                assert await mgr.is_reapable(restored) is True

    @pytest.mark.asyncio
    @pytest.mark.parametrize("status", ["completed", "failed", "cancelled"])
    async def test_a_finished_jobs_pod_with_the_marker_is_still_reaped(
        self, monkeypatch, status
    ):
        monkeypatch.delenv("CONTAINER_IDLE_RELEASE_ENABLED", raising=False)
        mgr, _ = _manager_with(None)
        inst = _waiting_job(
            _job_id(1), job_status=status, restore_required=True, pod_ip=None
        )
        assert await mgr.is_reapable(inst) is True

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("workspace", "expected"),
        [
            ({"status": "ready", "_snapshot_restore_required": True}, True),
            ({"status": "suspended", "_snapshot_restore_required": True}, True),
            ({"status": "ready", "_snapshot_restore_required": False}, False),
            ({"status": "ready"}, False),
            ({"status": "ready", "_snapshot_restore_required": "true"}, False),
        ],
    )
    async def test_list_instances_reports_the_restore_marker(self, workspace, expected):
        pod = _make_pod(
            "workspace-abc",
            labels={"srw/job-id": "job-uuid-1", "srw.io/component": "agent-workspace"},
        )
        job = {
            "id": "job-uuid-1",
            "status": "paused",
            "context": {"workspace_container": {**workspace, "pod_ip": "10.0.0.7"}},
        }
        mgr, *_ = _make_manager(pods=[pod], job_rows={"job-uuid-1": job})
        with patch(
            "orchestrator.services.lifecycle.workspace_manager.asyncio.to_thread",
            side_effect=_fake_to_thread,
        ):
            [inst] = await mgr.list_instances()
        assert inst.metadata["workspace_status"] == workspace["status"]
        assert inst.metadata["restore_required"] is expected


# =============================================================================
# The tick continues a restore nobody is waiting for
# =============================================================================

_WAKE = "orchestrator.services.lifecycle.workspace_manager.wake_job_workspace"


def _restoring(n: int, **overrides) -> Instance:
    """The Pod of a restore that was started and left: ``ready`` with the
    marker, its job paused."""

    return _waiting_job(
        _job_id(n),
        **{
            "job_status": "paused",
            "workspace_status": "ready",
            "restore_required": True,
            **overrides,
        },
    )


def _waking_manager(*, wake: bool = True):
    _, container, suspension, snapshot, db = _make_manager()
    dependencies = (
        WakeDependencies(
            store=db, workspace_suspension=suspension, preflight_timeout_seconds=1800.0
        )
        if wake
        else None
    )
    manager = WorkspaceInstanceManager(
        container_provisioner=container,
        suspension_service=suspension,
        snapshot_service=snapshot,
        db=db,
        **({"wake_dependencies": dependencies} if wake else {}),
    )
    return manager, dependencies


def _woken(wake: AsyncMock) -> list[str]:
    for call in wake.await_args_list:
        assert call.kwargs["inline"] is False
    return [call.args[0] for call in wake.await_args_list]


class TestContinueRestores:
    @pytest.mark.asyncio
    async def test_continue_restores_wakes_interrupted_restores(self):
        mgr, dependencies = _waking_manager()
        instances = [
            _restoring(1),
            _restoring(2),
            _restoring(3, restore_required=False),
            _restoring(4, job_status="completed"),
        ]
        wake = AsyncMock(return_value=WakeResult(WakeState.WAKING))
        with patch(_WAKE, wake):
            assert await mgr.continue_restores(instances) == 2
        assert _woken(wake) == [_job_id(1), _job_id(2)]
        for call in wake.await_args_list:
            assert call.kwargs["dependencies"] is dependencies

    @pytest.mark.asyncio
    async def test_continue_restores_is_bounded(self):
        mgr, _ = _waking_manager()
        instances = [_restoring(n) for n in range(1, 6)]
        wake = AsyncMock(return_value=WakeResult(WakeState.WAKING))
        with patch(_WAKE, wake):
            assert await mgr.continue_restores(instances) == 3
        assert _woken(wake) == [_job_id(1), _job_id(2), _job_id(3)]

    @pytest.mark.asyncio
    async def test_answers_other_than_waking_do_not_count(self):
        mgr, _ = _waking_manager()
        instances = [_restoring(n) for n in range(1, 8)]
        wake = AsyncMock(
            side_effect=[
                WakeResult(WakeState.HELD, "snapshot extraction failed on restore"),
                WakeResult(WakeState.WAKING),
                RuntimeError("database gone"),
                WakeResult(WakeState.UNAVAILABLE, "failed"),
                WakeResult(WakeState.WAKING),
                WakeResult(WakeState.READY),
                WakeResult(WakeState.WAKING),
            ]
        )
        with patch(_WAKE, wake):
            assert await mgr.continue_restores(instances) == 3
        # A raising wake is logged and the next job is asked.
        assert _woken(wake) == [_job_id(n) for n in range(1, 8)]

    @pytest.mark.asyncio
    @pytest.mark.parametrize("switch", [None, "true", "false"])
    async def test_continue_restores_needs_no_switch(self, monkeypatch, switch):
        if switch is None:
            monkeypatch.delenv("CONTAINER_IDLE_RELEASE_ENABLED", raising=False)
        else:
            monkeypatch.setenv("CONTAINER_IDLE_RELEASE_ENABLED", switch)

        def unread() -> bool:
            raise AssertionError("continue_restores read the release switch")

        monkeypatch.setattr(
            "orchestrator.services.lifecycle.workspace_manager."
            "container_idle_release_enabled",
            unread,
        )
        mgr, _ = _waking_manager()
        wake = AsyncMock(return_value=WakeResult(WakeState.WAKING))
        with patch(_WAKE, wake):
            assert await mgr.continue_restores([_restoring(1)]) == 1
        assert _woken(wake) == [_job_id(1)]

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "status", ["ready", "restoring", "created", "creating", "pending"]
    )
    async def test_every_status_a_restore_continues_is_woken(self, status):
        mgr, _ = _waking_manager()
        wake = AsyncMock(return_value=WakeResult(WakeState.WAKING))
        with patch(_WAKE, wake):
            assert (
                await mgr.continue_restores([_restoring(1, workspace_status=status)])
                == 1
            )
        assert _woken(wake) == [_job_id(1)]

    @pytest.mark.asyncio
    async def test_what_continue_restores_leaves_alone(self):
        mgr, _ = _waking_manager()
        session = _restoring(5)
        session.metadata["labels"] = {"srw/thread-id": _job_id(5)}
        instances = [
            # Asleep: it stays asleep until someone asks for the job.
            _restoring(1, workspace_status="suspended"),
            *(
                _restoring(2 + n, job_status=status)
                for n, status in enumerate(["completed", "failed", "cancelled"])
            ),
            session,
            _restoring(6, bound_row_missing=True),
            # Unhealthy: the tick's unhealthy delete takes it back to sleep.
            _restoring(7, pod_phase="Failed"),
            _restoring(8, pod_phase="Unknown"),
        ]
        unbound = _restoring(9)
        unbound.bound_to = None
        instances.append(unbound)
        wake = AsyncMock(return_value=WakeResult(WakeState.WAKING))
        with patch(_WAKE, wake):
            assert await mgr.continue_restores(instances) == 0
        wake.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_each_job_is_woken_once(self):
        mgr, _ = _waking_manager()
        old, new = (
            _restoring(1),
            _restoring(1, pod_uid="99999999-9999-4999-8999-999999999999"),
        )
        wake = AsyncMock(return_value=WakeResult(WakeState.WAKING))
        with patch(_WAKE, wake):
            assert await mgr.continue_restores([old, new]) == 1
        assert _woken(wake) == [_job_id(1)]

    @pytest.mark.asyncio
    async def test_without_wake_dependencies_nothing_is_woken(self):
        mgr, _ = _waking_manager(wake=False)
        wake = AsyncMock(return_value=WakeResult(WakeState.WAKING))
        with patch(_WAKE, wake):
            assert await mgr.continue_restores([_restoring(1)]) == 0
        wake.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_the_tick_continues_restores_after_the_idle_waits(self, monkeypatch):
        monkeypatch.delenv("CONTAINER_IDLE_RELEASE_ENABLED", raising=False)
        mgr, _ = _waking_manager()
        inst = _restoring(1)
        order: list[str] = []
        mgr.list_instances = AsyncMock(return_value=[inst])
        real_idle = mgr.reconcile_idle_waits

        async def idle(instances):
            order.append("idle")
            return await real_idle(instances)

        async def wake(job_id, **_kwargs):
            order.append("wake")
            return WakeResult(WakeState.WAKING)

        async def orphans():
            order.append("orphans")
            return 0

        mgr.reconcile_idle_waits = idle
        mgr.reap_orphans = orphans
        with patch(_WAKE, AsyncMock(side_effect=wake)):
            report = await InstanceLifecycleReconciler([mgr]).tick()
        assert report["workspace"]["restores_continued"] == 1
        assert order == ["idle", "wake", "orphans"]

    @pytest.mark.asyncio
    async def test_a_failing_continue_does_not_stop_the_tick(self):
        mgr, _ = _waking_manager()
        mgr.list_instances = AsyncMock(return_value=[_restoring(1)])
        mgr.continue_restores = AsyncMock(side_effect=RuntimeError("boom"))
        mgr.reap_orphans = AsyncMock(return_value=2)
        report = await InstanceLifecycleReconciler([mgr]).tick()
        assert report["workspace"]["restores_continued"] == 0
        assert report["workspace"]["orphans_reaped"] == 2


class TestUnhealthyPodUnderRestore:
    @pytest.mark.asyncio
    @pytest.mark.parametrize("snapshot_status", ["capturing", "capture_failed", None])
    @pytest.mark.parametrize("volume_ephemeral", [True, False])
    async def test_an_unhealthy_pod_under_restore_goes_back_to_suspended(
        self, snapshot_status, volume_ephemeral
    ):
        mgr, container, _suspension, snapshot, _db = _make_manager()
        inst = _restoring(
            1,
            pod_phase="Failed",
            snapshot_status=snapshot_status,
            volume_ephemeral=volume_ephemeral,
        )
        mgr.list_instances = AsyncMock(return_value=[inst])
        mgr.reap_orphans = AsyncMock(return_value=0)

        report = await InstanceLifecycleReconciler([mgr]).tick()

        assert report["workspace"]["unhealthy"] == 1
        _assert_exact_workspace_delete(container, WorkspaceOwner.job(_job_id(1)))
        prepare = container.prepare_workspace_cleanup_intent.await_args.kwargs
        assert prepare["target_disposition"] == "suspended"
        assert prepare["snapshot_restore_required"] is True
        assert prepare["suspended_at"]
        assert prepare["reclaim_shared_resources"] is False
        snapshot.capture_vm_snapshot.assert_not_awaited()

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("overrides", "expected"),
        [
            ({"restore_required": False, "snapshot_status": "capturing"}, "deleted"),
            ({"restore_required": False, "snapshot_status": None}, "deleted"),
            ({"restore_required": False, "snapshot_status": "available"}, "suspended"),
            (
                {
                    "restore_required": False,
                    "snapshot_status": "available",
                    "volume_ephemeral": False,
                },
                "deleted",
            ),
            ({"job_status": "completed", "snapshot_status": "capturing"}, "deleted"),
            ({"job_status": "cancelled", "snapshot_status": "available"}, "deleted"),
        ],
    )
    async def test_other_unhealthy_pods_settle_as_before(self, overrides, expected):
        mgr, container, _suspension, snapshot, _db = _make_manager()
        inst = _restoring(1, pod_phase="Failed", **overrides)
        mgr.list_instances = AsyncMock(return_value=[inst])
        mgr.reap_orphans = AsyncMock(return_value=0)

        await InstanceLifecycleReconciler([mgr]).tick()

        prepare = container.prepare_workspace_cleanup_intent.await_args.kwargs
        assert prepare["target_disposition"] == expected
        assert prepare["snapshot_restore_required"] is (expected == "suspended")
        snapshot.capture_vm_snapshot.assert_not_awaited()
