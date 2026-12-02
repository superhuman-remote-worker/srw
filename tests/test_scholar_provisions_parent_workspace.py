"""Tests for Phase 1: a pre-agent scholar provisions its PARENT's shared
workspace under the parent's identity, instead of self-provisioning a throwaway
pod.

Design: knowledge-base/knowledge/issues/scholar_selfprovisioned_workspace_misclassified_as_inherited.md
(Phase 1 — one parent-owned workspace). On an idle cluster the parent holds no
workspace when the scholar is dispatched. Rather than the scholar creating
`workspace-<scholarId>` (a wasted second pod that the parent then can't inherit),
the scholar drives `ensure_workspace(WorkspaceOwner.job(<parentId>))` — creating
the ONE pod `workspace-<parentId>`, whose ready context lands on the PARENT's row
automatically — then promotes itself to a normal inheriting subjob and rides it
via the already-shipped worktree machinery.

These tests exercise the three new helpers directly with mocked collaborators.
"""

from __future__ import annotations

from orchestrator.services.job_workspace_runtime import scholar_provision_parent_id
from orchestrator.services.workspace_lifecycle import EnsureOutcome
import json
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

import tests.conftest  # noqa: F401 — license/crypto/env shims + sys.path
import orchestrator.main as main
from orchestrator.application import preparation as preparation_composition
from orchestrator.services import (
    job_workspace_authority as job_workspace_authority_module,
)
from orchestrator.services import job_workspace_runtime as job_workspace_runtime_module
from orchestrator.services import workspace_lifecycle as workspace_lifecycle_module
from orchestrator.services import workspace_suspension as workspace_suspension_module
from orchestrator.services.job_workspace_wake import WakeResult, WakeState


def _ensure(outcome, status):
    """An ensure_workspace result. Use EnsureOutcome so the `is` identity
    checks inside the helper match (the enum is import-path sensitive under the
    conftest sys.path shims)."""
    return SimpleNamespace(outcome=outcome, status=status)


# --------------------------------------------------------------------------- #
# _scholar_provision_parent_id — pure marker extraction
# --------------------------------------------------------------------------- #
class TestScholarProvisionMarker:
    def test_marker_present_returns_parent_id(self):
        job = {
            "id": "scholar",
            "context": {"provisions_parent_workspace": "parent-uuid"},
        }
        assert scholar_provision_parent_id(job) == "parent-uuid"

    def test_marker_present_in_json_string_context(self):
        job = {"id": "s", "context": json.dumps({"provisions_parent_workspace": "p2"})}
        assert scholar_provision_parent_id(job) == "p2"

    def test_no_marker_returns_none(self):
        assert scholar_provision_parent_id({"id": "s", "context": {}}) is None

    def test_inheriting_scholar_is_not_a_provisioner(self):
        # An inheriting subjob (flag + copied container) must NOT be treated as a
        # provisioner — it rides an existing pod, it does not create one.
        job = {
            "id": "s",
            "context": {
                "inherits_parent_workspace": True,
                "workspace_container": {"status": "ready"},
            },
        }
        assert scholar_provision_parent_id(job) is None


# --------------------------------------------------------------------------- #
# _scholar_should_provision_parent_container — pure backend gate.
# (k8s/in-cluster enforcement lives at the dispatch seam, not here.)
# --------------------------------------------------------------------------- #
class TestScholarShouldProvision:
    def test_sandbox_backend_provisions(self):
        assert (
            job_workspace_runtime_module.scholar_should_provision_parent_container(
                {"workspace": {"backend": "sandbox"}},
                dependencies=preparation_composition.job_workspace_runtime_dependencies(
                    main.app.state.resources
                ),
            )
            is True
        )

    def test_unset_backend_provisions(self):
        # No explicit backend defaults to the sandbox container path.
        assert (
            job_workspace_runtime_module.scholar_should_provision_parent_container(
                {},
                dependencies=preparation_composition.job_workspace_runtime_dependencies(
                    main.app.state.resources
                ),
            )
            is True
        )
        assert (
            job_workspace_runtime_module.scholar_should_provision_parent_container(
                None,
                dependencies=preparation_composition.job_workspace_runtime_dependencies(
                    main.app.state.resources
                ),
            )
            is True
        )

    def test_vm_backend_does_not_provision(self):
        # VM/remote parents keep today's behavior (out of Slice 1 scope).
        assert (
            job_workspace_runtime_module.scholar_should_provision_parent_container(
                {"workspace": {"backend": "vm"}},
                dependencies=preparation_composition.job_workspace_runtime_dependencies(
                    main.app.state.resources
                ),
            )
            is False
        )
        assert (
            job_workspace_runtime_module.scholar_should_provision_parent_container(
                {"workspace": {"backend": "remote"}},
                dependencies=preparation_composition.job_workspace_runtime_dependencies(
                    main.app.state.resources
                ),
            )
            is False
        )

    def test_lite_backend_does_not_provision(self):
        assert (
            job_workspace_runtime_module.scholar_should_provision_parent_container(
                {"workspace": {"backend": "virtual"}},
                dependencies=preparation_composition.job_workspace_runtime_dependencies(
                    main.app.state.resources
                ),
            )
            is False
        )
        assert (
            job_workspace_runtime_module.scholar_should_provision_parent_container(
                {"workspace": {"backend": "none"}},
                dependencies=preparation_composition.job_workspace_runtime_dependencies(
                    main.app.state.resources
                ),
            )
            is False
        )


# --------------------------------------------------------------------------- #
# _provision_parent_workspace_for_scholar — the wait/promoted/fail state machine
# --------------------------------------------------------------------------- #
class _FakeConn:
    def __init__(self):
        self.executed = []

    async def execute(self, query, *args):
        self.executed.append((query, args))


class _FakeAcquire:
    def __init__(self, conn):
        self._conn = conn

    async def __aenter__(self):
        return self._conn

    async def __aexit__(self, *a):
        return False


READY_CONTAINER = {
    "status": "ready",
    "host": "workspace-parent.srw.svc.cluster.local",
    "pod_ip": "10.42.0.9",
    "port": 30022,
    "pod_name": "workspace-parent1234",
}


class TestProvisionParentWorkspaceForScholar:
    @pytest.fixture
    def scholar_job(self):
        return {"id": "aabbccdd-1111-2222-3333-444455556666", "config_name": "scholar"}

    @pytest.fixture
    def wire(self, monkeypatch):
        """Patch DB + ensure_workspace + unblock; return handles for assertions."""
        state = {"merge": [], "conn": _FakeConn(), "fail": AsyncMock()}

        monkeypatch.setattr(
            main.app.state.resources.postgres_db,
            "merge_job_context",
            AsyncMock(
                side_effect=lambda jid, delta: state["merge"].append((jid, delta))
            ),
        )
        monkeypatch.setattr(
            main.app.state.resources.postgres_db,
            "acquire",
            lambda: _FakeAcquire(state["conn"]),
        )
        monkeypatch.setattr(
            job_workspace_authority_module,
            "fail_subjob_and_unblock_parent",
            state["fail"],
        )
        return state

    @pytest.mark.asyncio
    async def test_pending_returns_wait(self, monkeypatch, scholar_job, wire):
        parent = {
            "id": "parent-uuid",
            "context": {"workspace_container": {"status": "creating"}},
            "config_override": {},
        }
        monkeypatch.setattr(
            main.app.state.resources.postgres_db,
            "get_job",
            AsyncMock(return_value=parent),
        )
        monkeypatch.setattr(
            workspace_lifecycle_module,
            "ensure_workspace",
            AsyncMock(return_value=_ensure(EnsureOutcome.PENDING, "creating")),
        )

        result = await job_workspace_authority_module.provision_parent_workspace_for_scholar(
            scholar_job,
            "parent-uuid",
            dependencies=preparation_composition.job_workspace_authority_dependencies(
                main.app.state.resources
            ),
        )

        assert result == "wait"
        assert state_unchanged(wire)

    @pytest.mark.asyncio
    async def test_failed_returns_fail_and_unblocks(
        self, monkeypatch, scholar_job, wire
    ):
        parent = {"id": "parent-uuid", "context": {}, "config_override": {}}
        monkeypatch.setattr(
            main.app.state.resources.postgres_db,
            "get_job",
            AsyncMock(return_value=parent),
        )
        monkeypatch.setattr(
            workspace_lifecycle_module,
            "ensure_workspace",
            AsyncMock(return_value=_ensure(EnsureOutcome.FAILED, "failed")),
        )

        result = await job_workspace_authority_module.provision_parent_workspace_for_scholar(
            scholar_job,
            "parent-uuid",
            dependencies=preparation_composition.job_workspace_authority_dependencies(
                main.app.state.resources
            ),
        )

        assert result == "fail"
        wire["fail"].assert_awaited_once()
        assert not wire["merge"]  # not promoted

    @pytest.mark.asyncio
    async def test_parent_creation_keeps_the_legacy_wait_on_an_exited_container(
        self, monkeypatch, scholar_job, wire
    ):
        # A failed parent creation fails only the scholar; the parent keeps
        # running. So it never opts in to failing on an exited container: the
        # creation must time out and settle instead of staying open (D3).
        parent = {"id": "parent-uuid", "context": {}, "config_override": {}}
        monkeypatch.setattr(
            main.app.state.resources.postgres_db,
            "get_job",
            AsyncMock(return_value=parent),
        )
        ensure = AsyncMock(return_value=_ensure(EnsureOutcome.PENDING, "creating"))
        monkeypatch.setattr(workspace_lifecycle_module, "ensure_workspace", ensure)

        await job_workspace_authority_module.provision_parent_workspace_for_scholar(
            scholar_job,
            "parent-uuid",
            dependencies=preparation_composition.job_workspace_authority_dependencies(
                main.app.state.resources
            ),
        )

        ensure.assert_awaited_once()
        assert not ensure.await_args.kwargs.get("fail_on_exited_container")

    @pytest.mark.asyncio
    async def test_missing_parent_returns_fail_without_provisioning(
        self, monkeypatch, scholar_job, wire
    ):
        monkeypatch.setattr(
            main.app.state.resources.postgres_db,
            "get_job",
            AsyncMock(return_value=None),
        )
        ensure = AsyncMock()
        monkeypatch.setattr(workspace_lifecycle_module, "ensure_workspace", ensure)

        result = await job_workspace_authority_module.provision_parent_workspace_for_scholar(
            scholar_job,
            "gone-uuid",
            dependencies=preparation_composition.job_workspace_authority_dependencies(
                main.app.state.resources
            ),
        )

        assert result == "fail"
        wire["fail"].assert_awaited_once()
        ensure.assert_not_awaited()  # never tried to provision a dead parent

    @pytest.mark.asyncio
    async def test_ready_promotes_scholar_to_inherit(
        self, monkeypatch, scholar_job, wire
    ):
        # Initial read: parent still creating (no host). Fresh read after ready:
        # the parent row now carries the ready container that create_workspace wrote.
        parent_creating = {
            "id": "parent-uuid",
            "context": {"workspace_container": {"status": "creating"}},
            "config_override": {"workspace": {"container": {"cpu": "2"}}},
        }
        parent_ready = {
            "id": "parent-uuid",
            "context": {"workspace_container": dict(READY_CONTAINER)},
            "config_override": {},
        }
        monkeypatch.setattr(
            main.app.state.resources.postgres_db,
            "get_job",
            AsyncMock(side_effect=[parent_creating, parent_ready]),
        )
        ensure = AsyncMock(return_value=_ensure(EnsureOutcome.READY, "ready"))
        monkeypatch.setattr(workspace_lifecycle_module, "ensure_workspace", ensure)

        result = await job_workspace_authority_module.provision_parent_workspace_for_scholar(
            scholar_job,
            "parent-uuid",
            dependencies=preparation_composition.job_workspace_authority_dependencies(
                main.app.state.resources
            ),
        )

        assert result == "promoted"
        wire["fail"].assert_not_awaited()
        # The parent's stored config_override carries legacy
        # workspace.container sizing (config_override above), but it never
        # reaches ensure_workspace: the provisioner resolves sizing itself
        # from the frozen execution snapshot, not from a caller/stored dict.
        ensure.assert_awaited_once()
        assert "ws_config" not in ensure.await_args.kwargs
        assert not {"cpu", "memory", "image"} & set(ensure.await_args.kwargs)
        # Persist only the inherit discriminator. Dispatch re-reads and overlays
        # the parent's ready runtime in memory; copying it here would claim
        # parent-owned Kubernetes authority on the child row.
        assert len(wire["merge"]) == 1
        jid, delta = wire["merge"][0]
        assert jid == scholar_job["id"]
        assert delta == {"inherits_parent_workspace": True}
        # worktree_path persisted for the injector: <scholarId[:8]>-<config_name>.
        assert len(wire["conn"].executed) == 1
        query, args = wire["conn"].executed[0]
        assert "worktree_path" in query
        assert args[0] == "/home/agent-host/workspace/worktrees/aabbccdd-scholar"
        assert args[1] == scholar_job["id"]


PARENT_POD_UID = "0b5a4c1e-4f7e-4e0e-9a51-2c1a3d4e5f60"
#: The parent's workspace after a release: the Pod is gone, the snapshot is
#: to be restored.
SUSPENDED_PARENT_WORKSPACE = {
    "provisioner": "k8s",
    "status": "suspended",
    "_snapshot_restore_required": True,
}
#: A restore's new Pod as its creation published it: ready, addressed and
#: attested, with the marker still set (being restored, or the restore failed).
NOT_RESTORED_PARENT_WORKSPACE = {
    **READY_CONTAINER,
    "provisioner": "k8s",
    "_runtime_incarnation": PARENT_POD_UID,
    "_snapshot_restore_required": True,
}
#: A running parent Pod that was never released.
RUNNING_PARENT_WORKSPACE = {
    key: value
    for key, value in NOT_RESTORED_PARENT_WORKSPACE.items()
    if key != "_snapshot_restore_required"
}
#: The parent's workspace restored onto a new Pod (B), while its release
#: record still names the Pod the release deleted (``PARENT_POD_UID``).
RESTORED_ON_A_NEW_POD_PARENT_WORKSPACE = {
    **NOT_RESTORED_PARENT_WORKSPACE,
    "_runtime_incarnation": "7e6d5c4b-3a29-4180-9f8e-0d1c2b3a4f5e",
    "_snapshot_restore_required": False,
}
RESTORE_FAILURE = "snapshot extraction failed on restore"


def _open_release_record(phase):
    return {
        "release_id": "4a3b2c1d-0e9f-4a8b-9c7d-6e5f4a3b2c1d",
        "phase": phase,
        "wait_status": "pending_review",
        "episode_id": "5b4c3d2e-1f0a-4b9c-8d7e-6f5a4b3c2d1e",
        "episode_revision": 1,
        "runtime_incarnation": PARENT_POD_UID,
        "workspace_generation": "6c5d4e3f-2a1b-4c0d-9e8f-7a6b5c4d3e2f",
        "ssh_host_key_fingerprint": "SHA256:" + "R" * 43,
        "recorded_at": "2026-12-02T01:00:00+00:00",
    }


class TestScholarWakesItsParent:
    """The scholar decides on its parent's own row before ``ensure_workspace``,
    which answers READY for a ready parent Pod whatever its restore marker
    says. Its step runs in the dispatcher's mutation lane, so a restore it
    starts is awaited there."""

    @pytest.fixture
    def scholar_job(self):
        return {"id": "aabbccdd-1111-2222-3333-444455556666", "config_name": "scholar"}

    @pytest.fixture
    def wire(self, monkeypatch):
        state = {"merge": [], "conn": _FakeConn(), "fail": AsyncMock()}
        monkeypatch.setattr(
            main.app.state.resources.postgres_db,
            "merge_job_context",
            AsyncMock(
                side_effect=lambda jid, delta: state["merge"].append((jid, delta))
            ),
        )
        monkeypatch.setattr(
            main.app.state.resources.postgres_db,
            "acquire",
            lambda: _FakeAcquire(state["conn"]),
        )
        monkeypatch.setattr(
            job_workspace_authority_module,
            "fail_subjob_and_unblock_parent",
            state["fail"],
        )
        state["ensure"] = AsyncMock(return_value=_ensure(EnsureOutcome.READY, "ready"))
        monkeypatch.setattr(
            workspace_lifecycle_module, "ensure_workspace", state["ensure"]
        )
        return state

    @staticmethod
    def _parent(monkeypatch, workspace, *, status="waiting", **context):
        parent = {
            "id": "parent-uuid",
            "status": status,
            "context": {"workspace_container": dict(workspace), **context},
            "config_override": {},
        }
        monkeypatch.setattr(
            main.app.state.resources.postgres_db,
            "get_job",
            AsyncMock(return_value=parent),
        )
        return parent

    @staticmethod
    def _wake(monkeypatch, answer):
        mock = AsyncMock(return_value=answer)
        monkeypatch.setattr(job_workspace_authority_module, "wake_job_workspace", mock)
        return mock

    @staticmethod
    async def _provision(scholar_job):
        return await job_workspace_authority_module.provision_parent_workspace_for_scholar(
            scholar_job,
            "parent-uuid",
            dependencies=preparation_composition.job_workspace_authority_dependencies(
                main.app.state.resources
            ),
        )

    @staticmethod
    def _assert_parent_woken_inline(mock):
        resources = main.app.state.resources
        mock.assert_awaited_once()
        assert mock.await_args.args == ("parent-uuid",)
        kwargs = mock.await_args.kwargs
        assert kwargs["inline"] is True
        assert kwargs.get("retry_held", False) is False
        dependencies = kwargs["dependencies"]
        assert dependencies.store is resources.postgres_db
        assert (
            dependencies.workspace_suspension
            is workspace_suspension_module.workspace_suspension_service
        )
        assert (
            dependencies.preflight_timeout_seconds
            == resources.settings.dispatch_preflight_timeout_seconds
        )

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "workspace",
        [SUSPENDED_PARENT_WORKSPACE, NOT_RESTORED_PARENT_WORKSPACE],
        ids=["suspended", "ready-with-marker"],
    )
    @pytest.mark.parametrize("state", [WakeState.WAKING, WakeState.RELEASING])
    async def test_scholar_provisioning_wakes_a_parent_that_is_not_restored(
        self, monkeypatch, scholar_job, wire, workspace, state
    ):
        self._parent(monkeypatch, workspace)
        woken = self._wake(monkeypatch, WakeResult(state))

        # What it answers today while the parent's workspace is provisioned.
        assert await self._provision(scholar_job) == "wait"

        self._assert_parent_woken_inline(woken)
        wire["ensure"].assert_not_awaited()
        assert state_unchanged(wire)

    @pytest.mark.asyncio
    async def test_scholar_provisioning_fails_when_the_parents_restore_is_held(
        self, monkeypatch, scholar_job, wire
    ):
        held = {"attempts": 5, "held": True, "last_error": RESTORE_FAILURE}
        self._parent(monkeypatch, SUSPENDED_PARENT_WORKSPACE, workspace_restore=held)
        woken = self._wake(monkeypatch, WakeResult(WakeState.HELD, RESTORE_FAILURE))

        assert await self._provision(scholar_job) == "fail"

        self._assert_parent_woken_inline(woken)
        wire["fail"].assert_awaited_once()
        failed_job, message = wire["fail"].await_args.args
        assert failed_job is scholar_job
        assert "parent workspace could not be restored" in message
        assert RESTORE_FAILURE in message
        wire["ensure"].assert_not_awaited()
        assert not wire["merge"]

    @staticmethod
    def _parent_rows(monkeypatch, before, after, answer):
        """The parent's row reads ``before`` until the wake is asked and
        ``after`` from then on; the wake answers ``answer``."""
        rows = {"current": before}

        async def get_job(job_id):
            assert job_id == "parent-uuid"
            return dict(rows["current"])

        async def wake_job_workspace(job_id, **kwargs):
            rows["current"] = after
            return answer

        woken = AsyncMock(side_effect=wake_job_workspace)
        monkeypatch.setattr(
            main.app.state.resources.postgres_db,
            "get_job",
            AsyncMock(side_effect=get_job),
        )
        monkeypatch.setattr(job_workspace_authority_module, "wake_job_workspace", woken)
        return woken

    @staticmethod
    def _row(workspace, *, status="waiting", **context):
        return {
            "id": "parent-uuid",
            "status": status,
            "context": {"workspace_container": dict(workspace), **context},
            "config_override": {},
        }

    @pytest.mark.asyncio
    async def test_scholar_provisioning_goes_on_when_the_parents_release_record_was_dropped(
        self, monkeypatch, scholar_job, wire
    ):
        # The wake dropped the open record; the fresh row's Pod is asked about.
        fresh = {**RUNNING_PARENT_WORKSPACE, "pod_ip": "10.42.0.10"}
        woken = self._parent_rows(
            monkeypatch,
            self._row(
                RUNNING_PARENT_WORKSPACE,
                idle_release=_open_release_record("captured"),
            ),
            self._row(fresh),
            WakeResult(WakeState.READY),
        )

        assert await self._provision(scholar_job) == "promoted"

        self._assert_parent_woken_inline(woken)
        wire["ensure"].assert_awaited_once()
        assert wire["ensure"].await_args.kwargs["current_status"] == "ready"

    @pytest.mark.asyncio
    async def test_scholar_provisioning_waits_when_the_fresh_row_needs_the_wake_again(
        self, monkeypatch, scholar_job, wire
    ):
        self._parent_rows(
            monkeypatch,
            self._row(
                RUNNING_PARENT_WORKSPACE,
                idle_release=_open_release_record("captured"),
            ),
            self._row(NOT_RESTORED_PARENT_WORKSPACE),
            WakeResult(WakeState.READY),
        )

        assert await self._provision(scholar_job) == "wait"

        wire["ensure"].assert_not_awaited()
        assert state_unchanged(wire)

    @pytest.mark.asyncio
    async def test_scholar_provisioning_asks_ensure_workspace_when_nothing_can_be_woken(
        self, monkeypatch, scholar_job, wire
    ):
        self._parent(
            monkeypatch,
            {
                "provisioner": "k8s",
                "status": "failed",
                "_snapshot_restore_required": True,
            },
        )
        woken = self._wake(monkeypatch, WakeResult(WakeState.UNAVAILABLE, "failed"))
        wire["ensure"].return_value = _ensure(EnsureOutcome.FAILED, "failed")

        # As at base: ensure_workspace answers for a parent with no usable
        # workspace, and its FAILED fails the scholar.
        assert await self._provision(scholar_job) == "fail"

        self._assert_parent_woken_inline(woken)
        wire["ensure"].assert_awaited_once()
        assert wire["ensure"].await_args.kwargs["current_status"] == "failed"
        wire["fail"].assert_awaited_once()
        assert not wire["merge"]

    @pytest.mark.asyncio
    async def test_scholar_provisioning_of_a_restored_parent_is_unchanged(
        self, monkeypatch, scholar_job, wire
    ):
        restored = {
            **NOT_RESTORED_PARENT_WORKSPACE,
            "_snapshot_restore_required": False,
        }
        self._parent(monkeypatch, restored)
        woken = self._wake(monkeypatch, WakeResult(WakeState.WAKING))

        assert await self._provision(scholar_job) == "promoted"

        woken.assert_not_awaited()
        wire["ensure"].assert_awaited_once()

    @pytest.mark.asyncio
    async def test_a_release_record_of_another_pod_does_not_hold_the_scholar(
        self, monkeypatch, scholar_job, wire
    ):
        # The re-review's row: the wake leaves a record of another Pod alone
        # and answers READY, so a scholar that asked it would wait for ever.
        self._parent(
            monkeypatch,
            RESTORED_ON_A_NEW_POD_PARENT_WORKSPACE,
            idle_release=_open_release_record("settling"),
        )
        woken = self._wake(monkeypatch, WakeResult(WakeState.READY))

        assert await self._provision(scholar_job) == "promoted"

        woken.assert_not_awaited()
        wire["ensure"].assert_awaited_once()
        assert wire["ensure"].await_args.kwargs["current_status"] == "ready"

    @pytest.mark.asyncio
    @pytest.mark.parametrize("status", ["completed", "failed", "cancelled"])
    @pytest.mark.parametrize(
        ("workspace", "context"),
        [
            (SUSPENDED_PARENT_WORKSPACE, {}),
            (NOT_RESTORED_PARENT_WORKSPACE, {}),
            (
                RUNNING_PARENT_WORKSPACE,
                {"idle_release": _open_release_record("captured")},
            ),
        ],
        ids=["suspended", "ready-with-marker", "running-with-open-record"],
    )
    async def test_scholar_provisioning_does_not_wake_a_finished_parent(
        self, monkeypatch, scholar_job, wire, workspace, context, status
    ):
        self._parent(monkeypatch, workspace, status=status, **context)
        woken = self._wake(monkeypatch, WakeResult(WakeState.WAKING))

        assert await self._provision(scholar_job) == "fail"

        woken.assert_not_awaited()
        wire["ensure"].assert_not_awaited()
        wire["fail"].assert_awaited_once()
        _, message = wire["fail"].await_args.args
        assert f"workspace is unavailable (parent status={status}" in message


def state_unchanged(wire) -> bool:
    """No promotion side effects happened."""
    return (
        not wire["merge"] and not wire["conn"].executed and not wire["fail"].await_count
    )
