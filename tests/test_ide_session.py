"""Unit tests for IDE session restore routing and container clone behavior."""

import asyncio
import copy
import hashlib
import json
import logging
import os
import shutil
import subprocess
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import ANY, AsyncMock, MagicMock, patch
from uuid import UUID

import pytest
import pytest_asyncio
from botocore.exceptions import (
    ClientError,
    EndpointConnectionError,
    IncompleteReadError,
)

from orchestrator.services import snapshot_service
from orchestrator.services.snapshot_service import SnapshotService
from tests.test_snapshot_service import FakeS3


IDE_RUNTIME = "11111111-1111-4111-8111-111111111111"
IDE_RESERVATION = "22222222-2222-4222-8222-222222222222"
IDE_CLAIM_TOKEN = 7
IDE_WORK_TOKEN = 11


@pytest.fixture(autouse=True)
def legacy_resource_cleanup(monkeypatch):
    """Synthetic IDE cleanup owners have no v3 resource charge."""
    import orchestrator.services.vm_workspace_recovery_store as recovery

    monkeypatch.setattr(
        recovery, "prepare_vm_cleanup_resource", AsyncMock(return_value=None)
    )


class _ExactIdeRuntimeDB:
    """Small concrete DB seam so permissive mocks cannot invent CAS authority."""

    def __init__(self, job: dict, *, cas_result: bool = True):
        self.job = job
        self.cas_result = cas_result
        self.cas_calls: list[tuple[str, dict, str]] = []
        self.unconditional_calls: list[tuple[str, dict]] = []

    async def get_job(self, job_id: str) -> dict:
        assert job_id == self.job["id"]
        return self.job

    async def merge_ide_session_context_if_runtime(
        self,
        job_id: str,
        session_updates: dict,
        *,
        expected_runtime_incarnation: str,
    ) -> bool:
        self.cas_calls.append((job_id, session_updates, expected_runtime_incarnation))
        return self.cas_result

    async def merge_ide_session_context(
        self, job_id: str, session_updates: dict
    ) -> bool:
        self.unconditional_calls.append((job_id, session_updates))
        return True


class _RestoreRecords:
    """The restore records the IDE service reads and writes, kept in memory.

    The three functions of ``job_workspace_restore_record`` the IDE calls,
    with that module's rules (proven on PostgreSQL in
    ``tests/test_job_workspace_restore_record_real_postgres.py``): the unit
    tests' store is an ``AsyncMock`` that cannot run their SQL.
    """

    def __init__(self):
        self.records: dict[tuple[str, str], dict] = {}
        self.calls: list[tuple[str, str, str]] = []

    def of(self, job_id, key="ide_restore"):
        record = self.records.get((job_id, key))
        return dict(record) if record is not None else None

    async def read(self, _pool, *, job_id, key="workspace_restore"):
        self.calls.append(("read", job_id, key))
        return self.of(job_id, key)

    async def attempt(
        self, _pool, *, job_id, error, max_attempts, key="workspace_restore"
    ):
        self.calls.append(("attempt", job_id, key))
        record = {
            "attempts": 0,
            "last_error": None,
            "held": False,
            "held_at": None,
            **self.records.get((job_id, key), {}),
        }
        record["attempts"] += 1
        record["last_error"] = error
        if record["attempts"] >= max(1, int(max_attempts)):
            record["held_at"] = record["held_at"] or "2026-12-03T12:00:00+00:00"
            record["held"] = True
        self.records[(job_id, key)] = record
        return dict(record)

    async def reset(self, _pool, *, job_id, key="workspace_restore"):
        self.calls.append(("reset", job_id, key))
        stored = self.records.get((job_id, key))
        if stored is None:
            return False
        self.records[(job_id, key)] = {
            **stored,
            "attempts": 0,
            "held": False,
            "held_at": None,
        }
        return stored.get("held") is True


@pytest.fixture
def ide_restore_records(monkeypatch):
    import orchestrator.services.ide_session as ide_session_module

    records = _RestoreRecords()
    monkeypatch.setattr(ide_session_module, "read_restore_record", records.read)
    monkeypatch.setattr(ide_session_module, "record_restore_attempt", records.attempt)
    monkeypatch.setattr(ide_session_module, "reset_restore_hold", records.reset)
    return records


@pytest.fixture
def browser_ide_transport_available(monkeypatch):
    """Present a deployment whose workspace is credential-bound.

    Both halves are needed: a root key, so the cheap environment gate passes,
    and a resolved target carrying a credential, so the per-workspace check
    does too. Tests that care about the *underlying* status resolution take
    this fixture so the advertisement layer stays out of their way.
    """

    from types import SimpleNamespace
    from unittest.mock import AsyncMock as _AsyncMock

    import orchestrator.services.ide_proxy as ide_proxy

    monkeypatch.setenv("IDE_CREDENTIAL_KEY", "test-root-key")
    monkeypatch.setattr(
        ide_proxy.ide_proxy_service,
        "resolve_target",
        _AsyncMock(return_value=SimpleNamespace(backend="k8s", credential="bound")),
    )


@pytest.fixture
def service_factory(ide_restore_records):
    from orchestrator.services.ide_session import IdeSessionService
    from orchestrator.services.container_provisioner import (
        ContainerProvisioner,
        WorkspaceRuntimeAttestation,
    )

    db = AsyncMock()
    db.merge_ide_session_context = AsyncMock()
    db.get_job = AsyncMock(
        side_effect=lambda job_id: {
            "id": job_id,
            "context": {
                "ide_session": {
                    "status": "restoring",
                    "restore_type": "k8s_container",
                    "pod_ip": "10.0.0.10",
                    "_runtime_incarnation": IDE_RUNTIME,
                    "_creation_reservation_id": IDE_RESERVATION,
                    "_creation_claim_token": str(IDE_CLAIM_TOKEN),
                }
            },
        }
    )

    container_provisioner = AsyncMock(spec_set=ContainerProvisioner)
    container_provisioner.is_available = True
    creation = {
        "id": IDE_RESERVATION,
        "operation_kind": "restore",
        "result_kind": "settled",
        "settled_at": "2026-08-27T00:00:00+00:00",
        "runtime_incarnation": IDE_RUNTIME,
        "claim_token": IDE_CLAIM_TOKEN,
    }
    container_provisioner.get_current_ide_creation_result = AsyncMock(
        return_value=creation
    )
    container_provisioner.get_ide_creation_result = AsyncMock(return_value=creation)

    async def claim_restore_work(
        _job_id, *, claimant, lease_seconds=300, expected_runtime_incarnation
    ):
        assert lease_seconds == 300
        assert expected_runtime_incarnation == IDE_RUNTIME
        return {
            **creation,
            "restore_work_claimed_by": claimant,
            "restore_work_claim_token": IDE_WORK_TOKEN,
            "restore_work_completed_at": None,
        }

    container_provisioner.claim_ide_restore_work = AsyncMock(
        side_effect=claim_restore_work
    )
    container_provisioner.renew_ide_restore_work = AsyncMock(
        side_effect=lambda _job_id, *, restore_work, **_kwargs: restore_work
    )
    container_provisioner.attest_ide_runtime = AsyncMock(
        return_value=WorkspaceRuntimeAttestation(
            backing_id=f"k8s-pod:test:{IDE_RUNTIME}",
            workspace_generation=IDE_RUNTIME,
            runtime_incarnation=IDE_RUNTIME,
            ssh_host_key_fingerprint=(
                "SHA256:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
            ),
            host="10.0.0.10",
            pod_ip="10.0.0.10",
        )
    )
    container_provisioner.release_ide_restore_work = AsyncMock(return_value=True)
    container_provisioner.complete_ide_restore_work = AsyncMock(return_value=True)
    container_provisioner.ide_pod_live = AsyncMock(return_value=True)

    vm_provisioner = AsyncMock()
    vm_provisioner.is_available = True

    svc = IdeSessionService()
    svc.connect(
        db=db,
        snapshot_service=AsyncMock(),
        vm_provisioner=vm_provisioner,
        gitea_client=None,
        container_provisioner=container_provisioner,
    )
    recovery_store = MagicMock()
    recovery_store.acquire_cleanup_permit = AsyncMock(
        return_value=MagicMock(allowed=True, admission_id=None)
    )
    svc._workspace_recovery_store = recovery_store
    return svc


def _k8s_ide_job(*, job_id: str, runtime_incarnation: str) -> dict:
    return {
        "id": job_id,
        "context": {
            "ide_session": {
                "status": "active",
                "restore_type": "k8s_container",
                "container_name": f"ide-{job_id[:12]}",
                "_runtime_incarnation": runtime_incarnation,
                "code_server_url": "https://ide.invalid",
            }
        },
    }


def _native_ide_cleanup(svc, state="settled", *, error=None):
    from orchestrator.services.container_provisioner import (
        ContainerProvisioner,
        WorkspaceCleanupOutcome,
    )

    provisioner = ContainerProvisioner()
    provisioner.reconcile_ide_cleanup_intent = AsyncMock(
        return_value=WorkspaceCleanupOutcome(state), side_effect=error
    )
    svc._container_provisioner = provisioner
    return provisioner.reconcile_ide_cleanup_intent


@pytest.mark.asyncio
async def test_vm_ide_delete_stands_down_for_workspace_recovery(
    service_factory,
) -> None:
    from types import SimpleNamespace

    job_id = "11111111-1111-4111-8111-111111111111"
    svc = service_factory
    svc._vm_provisioner.lifecycle_available = True
    svc._vm_provisioner.capture_vm_teardown_identity = AsyncMock(
        return_value=SimpleNamespace(
            provision_generation="aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa",
            vm_uid="bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb",
            rootdisk_pvc_uid="cccccccc-cccc-4ccc-8ccc-cccccccccccc",
        )
    )
    svc._vm_provisioner.release_vm_captured = AsyncMock()
    svc._vm_provisioner.delete_vm = AsyncMock(return_value=True)
    recovery_store = MagicMock()
    recovery_store.db.get_job = AsyncMock(return_value={"context": {}})
    recovery_store.acquire_cleanup_permit = AsyncMock(
        return_value=SimpleNamespace(
            allowed=False,
            reason="workspace_recovery_unresolved",
        )
    )
    svc._workspace_recovery_store = recovery_store

    assert not await svc._delete_ide_vm(job_id, "ide-vm")

    recovery_store.acquire_cleanup_permit.assert_awaited_once()
    svc._vm_provisioner.release_vm_captured.assert_not_awaited()
    svc._vm_provisioner.delete_vm.assert_not_awaited()


@pytest.mark.asyncio
async def test_stop_k8s_ide_stale_deletion_is_superseded_without_context_mutation(
    service_factory,
):
    from orchestrator.services.container_provisioner import RuntimeDeletionOutcome

    job_id = "11111111-1111-4111-8111-111111111111"
    runtime = "22222222-2222-4222-8222-222222222222"
    svc = service_factory
    db = _ExactIdeRuntimeDB(_k8s_ide_job(job_id=job_id, runtime_incarnation=runtime))
    svc._db = db
    svc._delete_k8s_ide_container_with_outcome = AsyncMock(
        return_value=RuntimeDeletionOutcome("stale_target_settled")
    )
    reconcile = _native_ide_cleanup(svc, "superseded")

    result = await svc.stop_session(job_id)

    assert result == {
        "status": "superseded",
        "job_id": job_id,
        "retryable": False,
    }
    assert db.cas_calls == []
    assert db.unconditional_calls == []
    reconcile.assert_awaited_once_with(job_id, expected_runtime_incarnation=runtime)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("outcome_state", "expected_result"),
    (
        ("current_deleted", "stopped"),
        ("refused", "cleanup_pending"),
    ),
)
async def test_stop_k8s_ide_projects_outcome_through_exact_runtime_cas(
    service_factory,
    outcome_state,
    expected_result,
):
    from orchestrator.services.container_provisioner import RuntimeDeletionOutcome

    job_id = "33333333-3333-4333-8333-333333333333"
    runtime = "44444444-4444-4444-8444-444444444444"
    svc = service_factory
    db = _ExactIdeRuntimeDB(_k8s_ide_job(job_id=job_id, runtime_incarnation=runtime))
    svc._db = db
    svc._delete_k8s_ide_container_with_outcome = AsyncMock(
        return_value=RuntimeDeletionOutcome(outcome_state)
    )
    reconcile = _native_ide_cleanup(svc)

    result = await svc.stop_session(job_id)

    assert result["status"] == expected_result
    if outcome_state == "current_deleted":
        assert len(db.cas_calls) == 1
        observed_job, updates, observed_runtime = db.cas_calls[0]
        assert observed_job == job_id
        assert observed_runtime == runtime
        assert updates["status"] == "expired"
        reconcile.assert_awaited_once_with(job_id, expected_runtime_incarnation=runtime)
    else:
        assert result["retryable"] is True
        assert db.cas_calls == []
        reconcile.assert_not_awaited()
    assert db.unconditional_calls == []


@pytest.mark.asyncio
async def test_stop_k8s_ide_cas_loss_preserves_successor(
    service_factory,
):
    from orchestrator.services.container_provisioner import RuntimeDeletionOutcome

    job_id = "55555555-5555-4555-8555-555555555555"
    runtime = "66666666-6666-4666-8666-666666666666"
    svc = service_factory
    db = _ExactIdeRuntimeDB(
        _k8s_ide_job(job_id=job_id, runtime_incarnation=runtime),
        cas_result=False,
    )
    svc._db = db
    svc._delete_k8s_ide_container_with_outcome = AsyncMock(
        return_value=RuntimeDeletionOutcome("current_deleted")
    )
    _native_ide_cleanup(svc)

    result = await svc.stop_session(job_id)

    assert result == {
        "status": "superseded",
        "job_id": job_id,
        "retryable": False,
    }
    assert len(db.cas_calls) == 1
    assert db.cas_calls[0][2] == runtime
    assert db.unconditional_calls == []


@pytest.mark.asyncio
@pytest.mark.parametrize("physical_state", ["current_deleted", "stale_target_settled"])
@pytest.mark.parametrize("fault", ["retryable", "exception", "missing"])
async def test_stop_k8s_ide_unsettled_cleanup_remains_retryable_without_projection(
    service_factory, physical_state, fault
):
    from orchestrator.services.container_provisioner import RuntimeDeletionOutcome

    job_id = "77777777-7777-4777-8777-777777777777"
    runtime = "88888888-8888-4888-8888-888888888888"
    svc = service_factory
    db = _ExactIdeRuntimeDB(_k8s_ide_job(job_id=job_id, runtime_incarnation=runtime))
    svc._db = db
    svc._delete_k8s_ide_container_with_outcome = AsyncMock(
        return_value=RuntimeDeletionOutcome(physical_state)
    )
    if fault == "missing":
        svc._container_provisioner = object()
    else:
        _native_ide_cleanup(
            svc,
            "retryable",
            error=RuntimeError("cleanup interrupted") if fault == "exception" else None,
        )

    assert await svc.stop_session(job_id) == {
        "status": "cleanup_pending",
        "job_id": job_id,
        "retryable": True,
    }
    assert db.cas_calls == []
    assert db.unconditional_calls == []


@pytest.mark.asyncio
@pytest.mark.parametrize("restore_type", ["k8s_container", "container", "vm"])
@pytest.mark.parametrize("identity", ["exact", "missing", "malformed"])
async def test_stop_retiring_ide_requires_exact_k8s_identity(
    service_factory, restore_type, identity
):
    from orchestrator.services.container_provisioner import RuntimeDeletionOutcome

    job_id = "99999999-9999-4999-8999-999999999999"
    runtime = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"
    job = _k8s_ide_job(job_id=job_id, runtime_incarnation=runtime)
    session = job["context"]["ide_session"]
    session.update(status="retiring_process_zero", restore_type=restore_type)
    if identity == "missing":
        session.pop("_runtime_incarnation")
    elif identity == "malformed":
        session["_runtime_incarnation"] = "not-a-runtime"
    svc = service_factory
    svc._db = _ExactIdeRuntimeDB(job)
    svc._delete_k8s_ide_container_with_outcome = AsyncMock(
        return_value=RuntimeDeletionOutcome("current_deleted")
    )
    _native_ide_cleanup(svc)

    result = await svc.stop_session(job_id)

    if restore_type == "k8s_container" and identity == "exact":
        assert result["status"] == "stopped"
    else:
        assert result["status"] == "no_active_session"
        svc._delete_k8s_ide_container_with_outcome.assert_not_awaited()


@pytest.mark.asyncio
async def test_restore_session_uses_snapshot_container_for_pod_snapshot(
    service_factory,
):
    """Pod snapshots should go through the IDE pod restore path."""
    svc = service_factory
    svc._restore_snapshot_container = AsyncMock(return_value=True)
    svc._restore_gitea_container = AsyncMock(return_value=True)
    svc._restore_vm_session = AsyncMock()

    svc._container_provisioner.is_available = True
    job = {
        "id": "job-0001",
        "context": {"snapshot": {"status": "available", "source_type": "pod"}},
    }

    await svc._restore_session("job-0001", job, "snapshot", 8, "16Gi")

    svc._restore_snapshot_container.assert_awaited_once()
    assert svc._restore_snapshot_container.await_args.args == ("job-0001", job)
    assert (
        svc._restore_snapshot_container.await_args.kwargs["settle_restore_work"]
        is False
    )
    svc._restore_vm_session.assert_not_awaited()
    svc._restore_gitea_container.assert_not_awaited()


@pytest.mark.asyncio
async def test_restore_session_falls_back_to_gitea_when_pod_snapshot_restore_fails(
    service_factory,
):
    """If pod snapshot restore fails, fallback to Gitea when possible."""
    svc = service_factory
    svc._restore_snapshot_container = AsyncMock(return_value=False)
    svc._restore_gitea_container = AsyncMock(return_value=True)
    svc._restore_vm_session = AsyncMock()

    svc._container_provisioner.is_available = True
    job = {
        "id": "job-0002",
        "repo_name": "demo/repo",
        "context": {"snapshot": {"status": "available", "source_type": "pod"}},
    }

    await svc._restore_session("job-0002", job, "snapshot", 8, "16Gi")

    svc._restore_snapshot_container.assert_awaited_once()
    svc._restore_gitea_container.assert_awaited_once()
    assert svc._restore_snapshot_container.await_args.args == ("job-0002", job)
    assert svc._restore_gitea_container.await_args.args == ("job-0002", job)
    svc._restore_vm_session.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_restore_from_gitea_logs_its_use_once(caplog):
    """One IDE restore from Git logs one ``git_restore_used`` line, in
    ``_restore_session``: for the Gitea choice and for the fallback after a
    Pod snapshot restore that did not succeed."""
    from orchestrator.services.ide_session import IdeSessionService

    async def git_restore_lines(source, job, restore_context=None):
        svc = IdeSessionService()
        svc._ide_restore_held = AsyncMock(return_value=False)
        svc._restore_gitea_container = AsyncMock(return_value=True)
        caplog.clear()
        with caplog.at_level(logging.WARNING, logger="shared.git_restore_deprecation"):
            await svc._restore_session(
                job["id"], job, source, 8, "16Gi", restore_context=restore_context
            )
        svc._restore_gitea_container.assert_awaited_once_with(job["id"], job)
        return [
            record.getMessage()
            for record in caplog.records
            if "git_restore_used" in record.getMessage()
        ]

    assert await git_restore_lines(
        "gitea", {"id": "job-git-0001", "repo_name": "demo/repo"}
    ) == ["git_restore_used path=IdeSessionService._restore_session owner=job-git-0001"]
    # Without a container provisioner the Pod snapshot path cannot run, so
    # the Gitea fallback does.
    assert await git_restore_lines(
        "snapshot",
        {
            "id": "job-git-0002",
            "repo_name": "demo/repo",
            "context": {"snapshot": {"status": "available", "source_type": "pod"}},
        },
        restore_context={"snapshot_type": "pod"},
    ) == ["git_restore_used path=IdeSessionService._restore_session owner=job-git-0002"]


@pytest.mark.asyncio
async def test_restore_session_marks_a_restore_from_gitea(service_factory):
    """On the Kubernetes path the IDE's record says whether it was opened
    from Git: ``from_git`` is True for the Gitea choice and for the fallback
    after a Pod snapshot restore that did not succeed, False for the
    snapshot. The record's ``source`` stays ``snapshot`` after a fallback:
    it chooses the path when the status is read again."""
    svc = service_factory
    written: list[dict] = []

    async def record(_job_id, updates, *, expected_runtime_incarnation):
        assert expected_runtime_incarnation == IDE_RUNTIME
        written.append(dict(updates))
        return True

    svc._set_session_context_if_runtime = AsyncMock(side_effect=record)
    svc._extract_snapshot_to_k8s_pod = AsyncMock(return_value=False)
    svc._repair_git_after_snapshot = AsyncMock(return_value=True)
    svc._seed_ide_profile_for_user = AsyncMock()
    svc._install_and_sync_managed_repository_over_ssh = AsyncMock(return_value=True)
    svc._wait_for_code_server = AsyncMock(return_value=True)
    svc._restore_snapshot_container = AsyncMock(wraps=svc._restore_snapshot_container)
    svc._restore_gitea_container = AsyncMock(wraps=svc._restore_gitea_container)
    job = {
        "id": "job-git-fallback",
        "repo_name": "demo/repo",
        "branch_name": "main",
        "context": {"snapshot": {"status": "available", "source_type": "pod"}},
    }
    restore_context = {
        "status": "restoring",
        "source": "snapshot",
        "snapshot_type": "pod",
    }

    await svc._restore_session(
        job["id"], job, "snapshot", 8, "16Gi", restore_context=restore_context
    )

    snapshot_kwargs = svc._restore_snapshot_container.await_args.kwargs
    gitea_kwargs = svc._restore_gitea_container.await_args.kwargs
    assert snapshot_kwargs["restore_context"] == {**restore_context, "from_git": False}
    assert gitea_kwargs["restore_context"] == {**restore_context, "from_git": True}
    # The caller's context is not changed.
    assert "from_git" not in restore_context
    restoring = [update for update in written if update.get("status") == "restoring"]
    assert [update["from_git"] for update in restoring] == [False, True]
    assert all(update["source"] == "snapshot" for update in restoring)

    # The Gitea choice itself.
    svc._restore_gitea_container.reset_mock()
    written.clear()
    await svc._restore_session(
        job["id"],
        job,
        "gitea",
        8,
        "16Gi",
        restore_context={**restore_context, "source": "gitea"},
    )
    assert (
        svc._restore_gitea_container.await_args.kwargs["restore_context"]["from_git"]
        is True
    )
    assert [
        update["from_git"] for update in written if update.get("status") == "restoring"
    ] == [True]


@pytest.mark.asyncio
@pytest.mark.parametrize("status", ["active", "idle", "restoring"])
@pytest.mark.parametrize(
    "from_git", [True, False, None], ids=["from_git", "not_from_git", "absent"]
)
async def test_ide_status_flags_a_git_fallback(service_factory, status, from_git):
    svc = service_factory
    ide = {
        "status": status,
        "restore_type": "k8s_container",
        "source": "snapshot",
        "code_server_url": None if status == "restoring" else "https://ide.invalid",
        "started_at": "2026-12-07T10:00:00+00:00",
    }
    svc._get_job = AsyncMock(
        side_effect=lambda job_id: {"id": job_id, "context": {"ide_session": ide}}
    )
    plain = await svc._resolve_session_status("job-git-status")
    if from_git is not None:
        ide["from_git"] = from_git

    result = await svc._resolve_session_status("job-git-status")

    assert result["status"] == status
    if from_git is True:
        assert result["git_fallback"] is True
        assert {
            key: value for key, value in result.items() if key != "git_fallback"
        } == plain
    else:
        assert "git_fallback" not in result
        assert result == plain


@pytest.mark.asyncio
@pytest.mark.parametrize("status", ["active", "idle", "restoring"])
@pytest.mark.parametrize("restore_type", ["vm", None], ids=["vm", "absent"])
async def test_only_a_kubernetes_ide_says_it_came_from_git(
    service_factory, status, restore_type
):
    """``from_git`` is written by a Kubernetes IDE only; on a VM or local
    restore it can be left from an earlier one."""
    svc = service_factory
    ide = {
        "status": status,
        "from_git": True,
        "code_server_url": None if status == "restoring" else "https://ide.invalid",
    }
    if restore_type is not None:
        ide["restore_type"] = restore_type
    svc._get_job = AsyncMock(
        return_value={"id": "job-git-vm", "context": {"ide_session": ide}}
    )

    result = await svc._resolve_session_status("job-git-vm")

    assert result["status"] == status
    assert "git_fallback" not in result


@pytest.mark.asyncio
@pytest.mark.parametrize("held", [False, True], ids=["failed", "restore_held"])
async def test_other_ide_answers_carry_no_git_flag(service_factory, held):
    svc = service_factory
    ide = {"status": "restoring" if held else "failed", "from_git": True}
    context = {"ide_session": ide}
    if held:
        context["ide_restore"] = {"attempts": 5, "held": True}
    svc._get_job = AsyncMock(return_value={"id": "job-git-held", "context": context})

    result = await svc._resolve_session_status("job-git-held")

    assert result["status"] == "failed"
    assert "git_fallback" not in result


@pytest.mark.asyncio
async def test_restore_session_routes_vm_snapshot_to_vm(service_factory):
    """VM snapshots stay on VM restore path."""
    svc = service_factory
    svc._restore_snapshot_container = AsyncMock(return_value=True)
    svc._restore_gitea_container = AsyncMock(return_value=True)
    svc._restore_vm_session = AsyncMock()

    job = {
        "id": "job-0003",
        "context": {"snapshot": {"status": "available", "source_type": "vm"}},
    }

    await svc._restore_session("job-0003", job, "snapshot", 8, "16Gi")

    svc._restore_vm_session.assert_awaited_once_with(
        "job-0003",
        job,
        "snapshot",
        8,
        "16Gi",
    )
    svc._restore_snapshot_container.assert_not_awaited()
    svc._restore_gitea_container.assert_not_awaited()


@pytest.mark.asyncio
async def test_restore_k8s_ide_container_clone_failure_releases_exact_b_for_retry(
    service_factory,
):
    """A transient Gitea failure must not absorb the durable restore receipt."""
    svc = service_factory
    svc._container_provisioner.create_ide_pod = AsyncMock(return_value="10.0.0.10")
    svc._install_and_sync_managed_repository_over_ssh = AsyncMock(return_value=False)
    svc._set_session_context_if_runtime = AsyncMock(return_value=True)

    ok = await svc._restore_k8s_ide_container(
        "job-0004",
        {"branch_name": "main", "repo_name": "demo/repo"},
        "demo/repo",
        "main",
    )

    assert ok is False
    svc._install_and_sync_managed_repository_over_ssh.assert_awaited_once_with(
        "job-0004",
        backend="sandbox",
        ssh_host="10.0.0.10",
        ssh_port=30022,
        branch="main",
        workspace_path="/home/agent-host/workspace",
        expected_host_key_fingerprint=(
            "SHA256:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
        ),
        mutation_authority=ANY,
    )
    svc._container_provisioner.complete_ide_restore_work.assert_not_awaited()
    svc._container_provisioner.delete_ide_pod.assert_not_awaited()
    svc._container_provisioner.release_ide_restore_work.assert_awaited_once_with(
        "job-0004",
        restore_work=ANY,
        claimant=ANY,
        retry_seconds=30,
    )


@pytest.mark.asyncio
async def test_ide_repository_key_stays_local_when_post_attestation_lease_is_lost(
    service_factory,
):
    """A reclaimed exact-B token receives no repository-key byte."""

    svc = service_factory
    secret = bytearray(b"private-key")
    svc._managed_repository_payload = AsyncMock(return_value={})
    svc._managed_git_command = MagicMock(return_value=("git-command", secret))
    svc._run_secret_stdin_process = AsyncMock(return_value=True)
    svc._set_session_context_if_runtime = AsyncMock(return_value=True)
    renew_calls = 0

    async def renew(_job_id, *, restore_work, **_kwargs):
        nonlocal renew_calls
        renew_calls += 1
        # Heartbeat entry and the tail's first attestation are current. The
        # key-specific fresh attestation/re-lock then observes reclamation.
        return restore_work if renew_calls <= 2 else None

    svc._container_provisioner.renew_ide_restore_work.side_effect = renew

    assert not await svc._restore_k8s_ide_container(
        "job-key-fenced",
        {"repo_name": "demo/repo", "branch_name": "main"},
        "demo/repo",
        "main",
    )

    assert renew_calls == 3
    svc._run_secret_stdin_process.assert_not_awaited()
    assert bytes(secret) == b"\x00" * len(secret)


@pytest.mark.asyncio
async def test_ide_repository_key_refuses_raw_coordinate_before_loading_secret(
    service_factory,
):
    svc = service_factory
    svc._managed_repository_payload = AsyncMock(
        side_effect=AssertionError("raw target must not load repository authority")
    )

    assert not await svc._install_and_sync_managed_repository_over_ssh(
        "job-raw-coordinate",
        backend="vm",
        ssh_host="10.0.0.10",
        ssh_port=22,
        branch="main",
        workspace_path="/home/agent-host/workspace",
    )

    svc._managed_repository_payload.assert_not_awaited()


@pytest.mark.asyncio
async def test_ide_repository_key_rejects_reused_ip_host_key_before_stdin(
    service_factory,
    caplog,
):
    """A same-IP successor with a different SSH key receives zero bytes."""

    svc = service_factory
    secret = bytearray(b"private-key")
    svc._managed_repository_payload = AsyncMock(return_value={})
    svc._managed_git_command = MagicMock(return_value=("git-command", secret))
    svc._run_secret_stdin_process = AsyncMock(return_value=True)
    attestation = svc._container_provisioner.attest_ide_runtime.return_value

    with (
        patch(
            "orchestrator.services.ssh_helpers._scan_pinned_host_key",
            new=AsyncMock(return_value=(None, b"SSH host key mismatch")),
        ),
        caplog.at_level("WARNING", logger="orchestrator.services.ide_session"),
    ):
        assert not await svc._install_and_sync_managed_repository_over_ssh(
            "job-reused-ip",
            backend="sandbox",
            ssh_host="10.0.0.10",
            ssh_port=30022,
            branch="main",
            workspace_path="/home/agent-host/workspace",
            expected_host_key_fingerprint=(attestation.ssh_host_key_fingerprint),
            mutation_authority=AsyncMock(return_value=attestation),
        )

    svc._run_secret_stdin_process.assert_not_awaited()
    assert bytes(secret) == b"\x00" * len(secret)
    diagnostic = "\n".join(record.getMessage() for record in caplog.records)
    assert "phase=host_key" in diagnostic
    assert "SSH host key mismatch" not in diagnostic


@pytest.mark.asyncio
async def test_ide_post_write_uid_replacement_cannot_settle_restore(service_factory):
    from orchestrator.services.container_provisioner import WorkspaceRuntimeAttestation

    svc = service_factory
    exact_b = svc._container_provisioner.attest_ide_runtime.return_value
    successor_c = WorkspaceRuntimeAttestation(
        backing_id="k8s-pod:test:33333333-3333-4333-8333-333333333333",
        workspace_generation="33333333-3333-4333-8333-333333333333",
        runtime_incarnation="33333333-3333-4333-8333-333333333333",
        ssh_host_key_fingerprint=("SHA256:BBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBB"),
        host=exact_b.host,
        pod_ip=exact_b.pod_ip,
    )
    svc._container_provisioner.attest_ide_runtime.side_effect = [
        exact_b,
        successor_c,
    ]
    svc._install_and_sync_managed_repository_over_ssh = AsyncMock(return_value=True)
    svc._wait_for_code_server = AsyncMock(return_value=True)
    svc._set_session_context_if_runtime = AsyncMock(return_value=True)

    assert not await svc._restore_k8s_ide_container(
        "job-post-write-c",
        {"repo_name": "demo/repo", "branch_name": "main"},
        "demo/repo",
        "main",
    )

    svc._install_and_sync_managed_repository_over_ssh.assert_awaited_once()
    svc._container_provisioner.complete_ide_restore_work.assert_not_awaited()
    svc._container_provisioner.ide_pod_live.assert_not_awaited()


@pytest.mark.asyncio
async def test_repository_key_ssh_is_killed_and_reaped_on_lease_cancellation(
    service_factory,
):
    """Heartbeat cancellation cannot leave a detached Git/key subprocess."""

    svc = service_factory
    process = MagicMock(returncode=None)
    process.stdin = MagicMock()
    process.stdin.drain = AsyncMock(return_value=None)
    process.stdin.wait_closed = AsyncMock(return_value=None)
    started = asyncio.Event()
    blocker = asyncio.Event()

    async def wait():
        started.set()
        if process.returncode is None:
            await blocker.wait()
        return process.returncode

    def kill():
        process.returncode = -9
        blocker.set()

    process.wait = AsyncMock(side_effect=wait)
    process.kill = MagicMock(side_effect=kill)
    secret = bytearray(b"private-key")

    with patch(
        "orchestrator.services.ide_session.asyncio.create_subprocess_exec",
        new=AsyncMock(return_value=process),
    ):
        task = asyncio.create_task(svc._run_secret_stdin_process(["ssh"], secret))
        await asyncio.wait_for(started.wait(), timeout=2)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

    process.kill.assert_called_once()
    assert process.wait.await_count >= 2
    assert bytes(secret) == b"\x00" * len(secret)


@pytest.mark.asyncio
async def test_restore_session_uses_long_vm_wait_estimate(
    service_factory, browser_ide_transport_available
):
    """VM source snapshots report the longer, realistic restore estimate."""
    svc = service_factory
    svc._db.get_job = AsyncMock(
        return_value={
            "id": "job-0005",
            "context": {"snapshot": {"status": "available", "source_type": "vm"}},
        }
    )
    svc._restore_session = AsyncMock(return_value=True)

    result = await svc.start_session("job-0005")

    assert result["status"] == "restoring"
    assert result["estimated_seconds"] == 420


@pytest.mark.asyncio
async def test_first_repo_ide_restore_uses_atomic_attempt_receipt(
    service_factory, browser_ide_transport_available
):
    svc = service_factory
    svc._db.get_job = AsyncMock(
        return_value={"id": "job-first-ide", "repo_name": "demo/repo", "context": {}}
    )
    svc._container_provisioner._ide_creation_plan = AsyncMock(
        return_value={"digest": "a" * 64}
    )
    reservation = {
        "id": IDE_RESERVATION,
        "claim_token": IDE_CLAIM_TOKEN,
        "reservation_generation": 1,
        "desired_manifest_digest": "a" * 64,
    }
    svc._db.begin_managed_ide_restore_attempt = AsyncMock(
        return_value={"disposition": "accepted", "reservation": reservation}
    )
    svc._restore_session = AsyncMock()

    result = await svc.start_session("job-first-ide")
    await asyncio.sleep(0)

    assert result["status"] == "restoring"
    svc._db.begin_managed_ide_restore_attempt.assert_awaited_once()
    assert (
        svc._db.begin_managed_ide_restore_attempt.await_args.kwargs[
            "desired_manifest_digest"
        ]
        == "a" * 64
    )
    assert svc._restore_session.await_args.kwargs["creation_reservation"] == reservation
    svc._db.merge_ide_session_context.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("outcome", "expected"),
    (("aborted", "stopped"), ("retryable", "cleanup_pending")),
)
async def test_stop_uidless_ide_restore_cancels_exact_attempt(
    service_factory, outcome, expected
):
    svc = service_factory
    attempt_id = "44444444-4444-4444-8444-444444444444"
    svc._db.get_job = AsyncMock(
        return_value={
            "id": "job-uidless-stop",
            "context": {
                "ide_session": {
                    "status": "restoring",
                    "restore_type": "k8s_container",
                    "_restore_attempt_id": attempt_id,
                    "_creation_reservation_id": IDE_RESERVATION,
                    "_creation_claim_token": str(IDE_CLAIM_TOKEN),
                }
            },
        }
    )
    svc._container_provisioner.cancel_ide_restore_attempt = AsyncMock(
        return_value={"reconciliation_outcome": outcome}
    )
    svc._delete_ide_vm = AsyncMock()
    svc._delete_ide_container = AsyncMock()

    result = await svc.stop_session("job-uidless-stop")

    assert result["status"] == expected
    assert svc._container_provisioner.cancel_ide_restore_attempt.await_args.kwargs == {
        "attempt_id": attempt_id,
        "reservation_id": IDE_RESERVATION,
        "claim_token": IDE_CLAIM_TOKEN,
    }
    svc._delete_ide_vm.assert_not_awaited()
    svc._delete_ide_container.assert_not_awaited()
    svc._db.merge_ide_session_context.assert_not_awaited()


@pytest.mark.asyncio
async def test_post_after_exact_uidless_abort_admits_new_ide_attempt(
    service_factory, browser_ide_transport_available
):
    svc = service_factory
    svc.get_session_status = AsyncMock(return_value={"status": "available"})
    svc._db.get_job = AsyncMock(
        return_value={
            "id": "job-after-zero-abort",
            "repo_name": "demo/repo",
            "context": {
                "ide_session": {
                    "status": "expired",
                    "restore_type": "k8s_container",
                    "source": "gitea",
                    "snapshot_type": "gitea",
                    "_restore_attempt_id": "44444444-4444-4444-8444-444444444444",
                }
            },
        }
    )
    svc._container_provisioner._ide_creation_plan = AsyncMock(
        return_value={"digest": "a" * 64}
    )
    svc._db.begin_managed_ide_restore_attempt = AsyncMock(
        return_value={
            "disposition": "accepted",
            "reservation": {
                "id": IDE_RESERVATION,
                "claim_token": IDE_CLAIM_TOKEN,
                "reservation_generation": 2,
                "desired_manifest_digest": "a" * 64,
            },
        }
    )
    svc._restore_session = AsyncMock()

    result = await svc.start_session("job-after-zero-abort")
    await asyncio.sleep(0)

    assert result["status"] == "restoring"
    svc._db.begin_managed_ide_restore_attempt.assert_awaited_once()
    assert (
        svc._restore_session.await_args.kwargs["creation_reservation"]["id"]
        == IDE_RESERVATION
    )


@pytest.mark.asyncio
async def test_concurrent_ide_post_loser_reports_winners_restoring_state(
    service_factory, browser_ide_transport_available
):
    svc = service_factory
    svc.get_session_status = AsyncMock(
        side_effect=[
            {"status": "available"},
            {"status": "restoring", "estimated_seconds": 45},
        ]
    )
    svc._db.get_job = AsyncMock(
        return_value={
            "id": "job-concurrent-post",
            "repo_name": "demo/repo",
            "context": {},
        }
    )
    svc._container_provisioner._ide_creation_plan = AsyncMock(
        return_value={"digest": "a" * 64}
    )
    svc._db.begin_managed_ide_restore_attempt = AsyncMock(
        return_value={"disposition": "held"}
    )
    svc._restore_session = AsyncMock()

    result = await svc.start_session("job-concurrent-post")

    assert result == {"status": "restoring", "estimated_seconds": 45}
    svc._restore_session.assert_not_awaited()


@pytest.mark.asyncio
async def test_maintenance_continues_expired_exact_ide_attempt_without_owner_post(
    service_factory,
):
    svc = service_factory
    attempt_id = "44444444-4444-4444-8444-444444444444"
    job = {
        "id": "job-expired-issuer",
        "repo_name": "demo/repo",
        "context": {
            "ide_session": {
                "status": "restoring",
                "source": "gitea",
                "snapshot_type": "gitea",
                "restore_type": "k8s_container",
                "_restore_attempt_id": attempt_id,
                "_creation_reservation_id": IDE_RESERVATION,
                "_creation_claim_token": str(IDE_CLAIM_TOKEN),
            }
        },
    }
    pending = {
        "id": IDE_RESERVATION,
        "owner_id": job["id"],
        "owner_kind": "job",
        "scope": "ide",
        "operation_kind": "restore",
        "phase": "reserved",
        "reservation_generation": 9,
        "claim_token": IDE_CLAIM_TOKEN,
        "desired_manifest_digest": "a" * 64,
        "lifecycle_fingerprint": {
            "restore_attempt_id": attempt_id,
            "restore_source": "gitea",
            "restore_snapshot_type": "gitea",
        },
    }
    claimed = {**pending, "claimed_by": "ide-maintenance", "claim_token": 8}
    svc._db.list_pending_ide_restore_attempts = AsyncMock(return_value=[pending])
    svc._db.get_job = AsyncMock(return_value=job)
    svc._db.reserve_managed_repository_workspace_creation = AsyncMock(
        return_value=claimed
    )
    svc._container_provisioner._ide_creation_plan = AsyncMock(
        return_value={"digest": "a" * 64}
    )
    svc._restore_session = AsyncMock()

    assert await svc.reconcile_pending_ide_restore_attempts(limit=1) == 1
    await asyncio.sleep(0)

    assert svc._db.reserve_managed_repository_workspace_creation.await_count == 1
    assert (
        svc._db.reserve_managed_repository_workspace_creation.await_args.kwargs[
            "expected_existing_reservation_id"
        ]
        == IDE_RESERVATION
    )
    assert (
        svc._db.reserve_managed_repository_workspace_creation.await_args.kwargs[
            "expected_restore_attempt_id"
        ]
        == attempt_id
    )
    assert svc._restore_session.await_args.kwargs["creation_reservation"] == claimed


@pytest.mark.asyncio
async def test_replacement_restore_passes_fresh_request_context_to_first_b_publication(
    service_factory,
):
    svc = service_factory
    retired = "33333333-3333-4333-8333-333333333333"
    request = {
        "status": "restoring",
        "source": "gitea",
        "snapshot_type": "gitea",
        "started_at": "2026-09-28T05:00:00+00:00",
        "last_activity": None,
        "code_server_url": None,
        "max_lifetime_minutes": 240,
    }
    svc._create_or_resume_k8s_ide = AsyncMock(return_value=None)

    await svc._restore_session(
        "job-replacement-b",
        {"id": "job-replacement-b", "repo_name": "demo/repo"},
        "gitea",
        8,
        "16Gi",
        restore_operation_id=retired,
        restore_context=request,
    )

    assert svc._create_or_resume_k8s_ide.await_args.kwargs == {
        "operation_id": retired,
        "creation_reservation": None,
        "expected_runtime": None,
        "replacement_restore_context": request,
    }


@pytest.mark.asyncio
async def test_maintenance_continues_settled_ide_restore_work_without_recreating_pod(
    service_factory,
):
    svc = service_factory
    attempt_id = "44444444-4444-4444-8444-444444444444"
    job = {
        "id": "job-settled-issuer",
        "repo_name": "demo/repo",
        "context": {
            "ide_session": {
                "status": "restoring",
                "source": "gitea",
                "snapshot_type": "gitea",
                "restore_type": "k8s_container",
                "_restore_attempt_id": attempt_id,
                "_creation_reservation_id": IDE_RESERVATION,
                "_creation_claim_token": str(IDE_CLAIM_TOKEN),
                "_runtime_incarnation": IDE_RUNTIME,
            }
        },
    }
    settled = {
        "id": IDE_RESERVATION,
        "owner_id": job["id"],
        "reservation_generation": 9,
        "claim_token": IDE_CLAIM_TOKEN,
        "desired_manifest_digest": "a" * 64,
        "lifecycle_fingerprint": {"restore_attempt_id": attempt_id},
        "runtime_incarnation": UUID(IDE_RUNTIME),
        "result_kind": "settled",
    }
    svc._db.list_pending_ide_restore_attempts = AsyncMock(return_value=[settled])
    svc._db.get_job = AsyncMock(return_value=job)
    svc._db.reserve_managed_repository_workspace_creation = AsyncMock()
    svc._restore_session = AsyncMock()

    assert await svc.reconcile_pending_ide_restore_attempts(limit=1) == 1
    await asyncio.sleep(0)

    svc._db.reserve_managed_repository_workspace_creation.assert_not_awaited()
    assert (
        svc._restore_session.await_args.kwargs["expected_restore_runtime"]
        == IDE_RUNTIME
    )
    assert "creation_reservation" not in svc._restore_session.await_args.kwargs


@pytest.mark.asyncio
async def test_ide_maintenance_tick_runs_attempt_continuation_before_ttl():
    from orchestrator.services.ide_session import ide_session_ttl_sweeper

    shutdown = asyncio.Event()
    ide_sessions = MagicMock()
    ide_sessions.reconcile_pending_ide_restore_attempts = AsyncMock(return_value=1)

    async def check_ttl():
        shutdown.set()
        return 0

    ide_sessions.check_ttl_all = AsyncMock(side_effect=check_ttl)
    await ide_session_ttl_sweeper(shutdown, ide_sessions=ide_sessions)
    ide_sessions.reconcile_pending_ide_restore_attempts.assert_awaited_once()


@pytest.mark.asyncio
@pytest.mark.parametrize("ended_as", ["expired", "deleted"])
async def test_start_ended_k8s_ide_never_reactivates_runtime_a(
    service_factory, browser_ide_transport_available, ended_as
):
    """The exact ended UID is the stable restore operation, not a row update.

    Stop and the timeouts end an IDE as ``expired``, the end of its job as
    ``deleted``.
    """

    retired = "33333333-3333-4333-8333-333333333333"
    svc = service_factory
    svc._db.get_job = AsyncMock(
        return_value={
            "id": "job-expired-a",
            "repo_name": "demo/repo",
            "context": {
                "ide_session": {
                    "status": ended_as,
                    "restore_type": "k8s_container",
                    "_runtime_incarnation": retired,
                    "_creation_reservation_id": IDE_RESERVATION,
                    "_creation_claim_token": str(IDE_CLAIM_TOKEN),
                }
            },
        }
    )
    svc._restore_session = AsyncMock()

    result = await svc.start_session("job-expired-a")
    await asyncio.sleep(0)

    assert result["status"] == "restoring"
    svc._db.merge_ide_session_context.assert_not_awaited()
    assert svc._restore_session.await_args.kwargs["restore_operation_id"] == retired


@pytest.mark.asyncio
async def test_start_replays_receipt_backed_restoring_b_after_process_restart(
    service_factory, browser_ide_transport_available
):
    """A new service process resumes B instead of treating restoring as live work."""

    svc = service_factory
    svc._db.get_job = AsyncMock(
        return_value={
            "id": "job-restoring-b",
            "repo_name": "demo/repo",
            "context": {
                "ide_session": {
                    "status": "restoring",
                    "source": "gitea",
                    "snapshot_type": "gitea",
                    "restore_type": "k8s_container",
                    "pod_ip": "10.0.0.10",
                    "_runtime_incarnation": IDE_RUNTIME,
                    "_creation_reservation_id": IDE_RESERVATION,
                    "_creation_claim_token": str(IDE_CLAIM_TOKEN),
                    "estimated_seconds": 45,
                    "cpu_cores": 4,
                    "memory": "8Gi",
                }
            },
        }
    )
    svc._restore_session = AsyncMock()

    result = await svc.start_session("job-restoring-b")
    await asyncio.sleep(0)

    assert result["status"] == "restoring"
    svc._restore_session.assert_awaited_once_with(
        "job-restoring-b",
        ANY,
        "gitea",
        4,
        "8Gi",
        restore_operation_id=None,
        restore_context={"snapshot_type": "gitea"},
        expected_restore_runtime=IDE_RUNTIME,
    )
    svc._container_provisioner.create_ide_pod.assert_not_awaited()
    svc._db.merge_ide_session_context.assert_not_awaited()


@pytest.mark.asyncio
async def test_concurrent_start_reuses_one_local_receipt_backed_restore_task(
    service_factory, browser_ide_transport_available
):
    svc = service_factory
    svc._db.get_job = AsyncMock(
        return_value={
            "id": "job-restoring-b",
            "repo_name": "demo/repo",
            "context": {
                "ide_session": {
                    "status": "restoring",
                    "source": "gitea",
                    "snapshot_type": "gitea",
                    "restore_type": "k8s_container",
                    "pod_ip": "10.0.0.10",
                    "_runtime_incarnation": IDE_RUNTIME,
                    "_creation_reservation_id": IDE_RESERVATION,
                    "_creation_claim_token": str(IDE_CLAIM_TOKEN),
                }
            },
        }
    )
    started = asyncio.Event()
    release = asyncio.Event()

    async def restore(*_args, **_kwargs):
        started.set()
        await release.wait()

    svc._restore_session = AsyncMock(side_effect=restore)
    try:
        assert (await svc.start_session("job-restoring-b"))["status"] == "restoring"
        await started.wait()
        assert (await svc.start_session("job-restoring-b"))["status"] == "restoring"
        assert svc._restore_session.await_count == 1
    finally:
        release.set()
        await asyncio.sleep(0)


@pytest.mark.asyncio
@pytest.mark.parametrize("successor_won", (False, True))
async def test_snapshot_failure_releases_only_exact_receipt_b(
    service_factory,
    successor_won,
):
    """The no-repo failure cannot rewrite retired A or later successor C."""

    retired = "33333333-3333-4333-8333-333333333333"
    svc = service_factory
    svc._restore_snapshot_container = AsyncMock(return_value=False)
    svc._set_session_context_if_runtime = AsyncMock(return_value=True)
    if successor_won:
        svc._db.get_job = AsyncMock(
            return_value={
                "id": "job-snapshot-b",
                "context": {
                    "snapshot": {"status": "available", "source_type": "pod"},
                    "ide_session": {
                        "status": "restoring",
                        "restore_type": "k8s_container",
                        "pod_ip": "10.0.0.11",
                        "_runtime_incarnation": "44444444-4444-4444-8444-444444444444",
                        "_creation_reservation_id": "55555555-5555-4555-8555-555555555555",
                        "_creation_claim_token": "9",
                    },
                },
            }
        )

    job = {
        "id": "job-snapshot-b",
        "context": {"snapshot": {"status": "available", "source_type": "pod"}},
    }
    await svc._restore_session(
        "job-snapshot-b",
        job,
        "snapshot",
        8,
        "16Gi",
        restore_operation_id=retired,
        restore_context={"snapshot_type": "pod"},
    )

    svc._db.merge_ide_session_context.assert_not_awaited()
    svc._set_session_context_if_runtime.assert_not_awaited()
    svc._container_provisioner.complete_ide_restore_work.assert_not_awaited()
    if successor_won:
        svc._container_provisioner.release_ide_restore_work.assert_not_awaited()
    else:
        svc._container_provisioner.release_ide_restore_work.assert_awaited_once()


@pytest.mark.asyncio
async def test_expired_ide_a_creates_and_publishes_only_exact_b(service_factory):
    retired = "33333333-3333-4333-8333-333333333333"
    svc = service_factory
    svc._set_session_context_if_runtime = AsyncMock(return_value=True)
    svc._install_and_sync_managed_repository_over_ssh = AsyncMock(return_value=True)
    svc._wait_for_code_server = AsyncMock(return_value=True)

    assert await svc._restore_k8s_ide_container(
        "job-expired-a",
        {"repo_name": "demo/repo"},
        "demo/repo",
        "main",
        restore_operation_id=retired,
        restore_context={"started_at": "now"},
    )

    svc._container_provisioner.create_ide_pod.assert_awaited_once_with(
        "job-expired-a", operation_id=retired
    )
    svc._container_provisioner.get_ide_creation_result.assert_awaited_once_with(
        "job-expired-a", operation_id=retired
    )
    assert all(
        call.kwargs == {"expected_runtime_incarnation": IDE_RUNTIME}
        for call in svc._set_session_context_if_runtime.await_args_list
    )
    svc._db.merge_ide_session_context.assert_not_awaited()


@pytest.mark.asyncio
async def test_expired_ide_lost_create_response_reuses_same_b(service_factory):
    retired = "33333333-3333-4333-8333-333333333333"
    svc = service_factory
    svc._container_provisioner.create_ide_pod.side_effect = RuntimeError(
        "response lost after settlement"
    )
    svc._set_session_context_if_runtime = AsyncMock(return_value=True)
    svc._install_and_sync_managed_repository_over_ssh = AsyncMock(return_value=True)
    svc._wait_for_code_server = AsyncMock(return_value=True)

    assert await svc._restore_k8s_ide_container(
        "job-expired-a",
        {"repo_name": "demo/repo"},
        "demo/repo",
        "main",
        restore_operation_id=retired,
    )

    svc._container_provisioner.get_ide_creation_result.assert_awaited_once_with(
        "job-expired-a", operation_id=retired
    )


@pytest.mark.asyncio
async def test_ide_ready_cas_loss_preserves_successor_c(service_factory):
    svc = service_factory
    svc._set_session_context_if_runtime = AsyncMock(return_value=True)
    svc._container_provisioner.complete_ide_restore_work.return_value = False
    svc._install_and_sync_managed_repository_over_ssh = AsyncMock(return_value=True)
    svc._wait_for_code_server = AsyncMock(return_value=True)

    assert not await svc._restore_k8s_ide_container(
        "job-current-b",
        {"repo_name": "demo/repo"},
        "demo/repo",
        "main",
    )

    svc._container_provisioner.create_ide_pod.assert_not_awaited()
    assert svc._container_provisioner.complete_ide_restore_work.await_count == 2
    assert not any(
        call.args[1].get("status") == "active"
        for call in svc._set_session_context_if_runtime.await_args_list
    )
    svc._db.merge_ide_session_context.assert_not_awaited()


@pytest.mark.asyncio
async def test_two_ide_service_instances_run_exact_b_effects_once(service_factory):
    """Two orchestrator replicas cannot concurrently mutate one restored Pod."""

    from orchestrator.services.ide_session import IdeSessionService

    first = service_factory
    second = IdeSessionService()
    second.connect(
        db=first._db,
        snapshot_service=first._snapshot_service,
        vm_provisioner=first._vm_provisioner,
        gitea_client=first._gitea_client,
        container_provisioner=first._container_provisioner,
    )
    shared = first._container_provisioner
    claimed = False

    async def claim(
        _job_id, *, claimant, lease_seconds=300, expected_runtime_incarnation
    ):
        nonlocal claimed
        assert lease_seconds == 300
        assert expected_runtime_incarnation == IDE_RUNTIME
        if claimed:
            return None
        claimed = True
        return {
            **shared.get_current_ide_creation_result.return_value,
            "restore_work_claimed_by": claimant,
            "restore_work_claim_token": IDE_WORK_TOKEN,
            "restore_work_completed_at": None,
        }

    shared.claim_ide_restore_work.side_effect = claim
    started = asyncio.Event()
    finish = asyncio.Event()

    async def install(*_args, **_kwargs):
        started.set()
        await finish.wait()
        return True

    first._install_and_sync_managed_repository_over_ssh = AsyncMock(side_effect=install)
    first._wait_for_code_server = AsyncMock(return_value=True)
    first._set_session_context_if_runtime = AsyncMock(return_value=True)
    second._install_and_sync_managed_repository_over_ssh = AsyncMock(return_value=True)
    second._wait_for_code_server = AsyncMock(return_value=True)
    second._set_session_context_if_runtime = AsyncMock(return_value=True)
    job = {"repo_name": "demo/repo", "branch_name": "main"}

    first_task = asyncio.create_task(
        first._restore_k8s_ide_container("job-cross-replica", job, "demo/repo", "main")
    )
    await started.wait()
    assert not await second._restore_k8s_ide_container(
        "job-cross-replica", job, "demo/repo", "main"
    )
    finish.set()
    assert await first_task

    first._install_and_sync_managed_repository_over_ssh.assert_awaited_once()
    second._install_and_sync_managed_repository_over_ssh.assert_not_awaited()
    shared.complete_ide_restore_work.assert_awaited_once()


@pytest.mark.asyncio
async def test_ide_restart_reclaims_expired_work_token(service_factory):
    svc = service_factory
    creation = svc._container_provisioner.get_current_ide_creation_result.return_value

    async def reclaim(
        _job_id, *, claimant, lease_seconds=300, expected_runtime_incarnation
    ):
        assert expected_runtime_incarnation == IDE_RUNTIME
        return {
            **creation,
            "restore_work_claimed_by": claimant,
            "restore_work_claim_token": 97,
            "restore_work_completed_at": None,
        }

    svc._container_provisioner.claim_ide_restore_work.side_effect = reclaim
    svc._install_and_sync_managed_repository_over_ssh = AsyncMock(return_value=True)
    svc._wait_for_code_server = AsyncMock(return_value=True)
    svc._set_session_context_if_runtime = AsyncMock(return_value=True)

    assert await svc._restore_k8s_ide_container(
        "job-reclaimed", {"repo_name": "demo/repo"}, "demo/repo", "main"
    )

    complete = svc._container_provisioner.complete_ide_restore_work
    assert complete.await_args.kwargs["restore_work"]["restore_work_claim_token"] == 97


@pytest.mark.asyncio
async def test_ide_lost_completion_response_replays_same_claim(service_factory):
    svc = service_factory
    svc._install_and_sync_managed_repository_over_ssh = AsyncMock(return_value=True)
    svc._wait_for_code_server = AsyncMock(return_value=True)
    svc._set_session_context_if_runtime = AsyncMock(return_value=True)
    svc._container_provisioner.complete_ide_restore_work.side_effect = [
        RuntimeError("response lost after commit"),
        True,
    ]

    assert await svc._restore_k8s_ide_container(
        "job-lost-complete", {"repo_name": "demo/repo"}, "demo/repo", "main"
    )

    calls = svc._container_provisioner.complete_ide_restore_work.await_args_list
    assert len(calls) == 2
    assert calls[0].kwargs["restore_work"] is calls[1].kwargs["restore_work"]
    assert calls[0].kwargs["claimant"] == calls[1].kwargs["claimant"]


@pytest.mark.asyncio
async def test_lost_ide_lease_blocks_snapshot_and_gitea_fallback_effects(
    service_factory,
):
    """A known-stale token cannot gain a fresh 60s mutation window."""

    svc = service_factory
    svc._container_provisioner.renew_ide_restore_work.side_effect = (
        lambda *_args, **_kwargs: None
    )
    svc._container_provisioner.complete_ide_restore_work.return_value = False
    svc._extract_snapshot_to_k8s_pod = AsyncMock(return_value=True)
    svc._repair_git_after_snapshot = AsyncMock(return_value=True)
    svc._seed_ide_profile_for_user = AsyncMock()
    svc._install_and_sync_managed_repository_over_ssh = AsyncMock(return_value=True)
    svc._wait_for_code_server = AsyncMock(return_value=True)
    job = {
        "id": "job-stale-lease",
        "repo_name": "demo/repo",
        "branch_name": "main",
        "context": {"snapshot": {"status": "available", "source_type": "pod"}},
    }

    await svc._restore_session(
        "job-stale-lease",
        job,
        "snapshot",
        8,
        "16Gi",
        restore_context={"snapshot_type": "pod"},
    )

    # Both snapshot and fallback enter through synchronous renewal. The second
    # attempt still owns no authority and reaches none of its external work.
    assert svc._container_provisioner.renew_ide_restore_work.await_count == 2
    svc._extract_snapshot_to_k8s_pod.assert_not_awaited()
    svc._repair_git_after_snapshot.assert_not_awaited()
    svc._seed_ide_profile_for_user.assert_not_awaited()
    svc._install_and_sync_managed_repository_over_ssh.assert_not_awaited()
    svc._wait_for_code_server.assert_not_awaited()


@pytest.mark.asyncio
async def test_restore_vm_session_marks_unavailable_when_orchestrator_cannot_reach(
    service_factory,
):
    """VM restore refuses before provisioning or endpoint discovery."""
    svc = service_factory
    svc._vm_provisioner.create_vm = AsyncMock(return_value=True)
    svc._wait_for_vm_ready = AsyncMock(return_value=(None, None))
    svc._get_job = AsyncMock(
        return_value={
            "id": "job-0006",
            "context": {"vm": {"ssh_host": "100.64.23.44"}},
        }
    )

    await svc._restore_vm_session("job-0006", {"id": "job-0006"}, "snapshot", 8, "16Gi")

    last_ctx = svc._db.merge_ide_session_context.await_args_list[-1]
    assert last_ctx.kwargs == {}
    assert last_ctx.args[1]["status"] == "unavailable"
    assert last_ctx.args[1]["error"] == (
        "VM IDE restore awaits exact generation authority"
    )
    svc._vm_provisioner.create_vm.assert_not_awaited()
    svc._wait_for_vm_ready.assert_not_awaited()
    svc._snapshot_service.download_snapshot.assert_not_awaited()


@pytest.mark.asyncio
async def test_wait_for_vm_ready_returns_none_on_unroutable_host(service_factory):
    """The wait loop should abandon VM restore as soon as host is unroutable."""
    svc = service_factory
    svc._get_job = AsyncMock(
        return_value={
            "id": "job-0007",
            "context": {"vm": {"ssh_host": "100.64.23.44", "status": "creating"}},
        }
    )

    with patch(
        "orchestrator.services.ide_session.orchestrator_can_reach",
        return_value=False,
    ):
        ssh_host, ssh_port = await svc._wait_for_vm_ready("job-0007", timeout=5)

    assert ssh_host is None
    assert ssh_port is None


@pytest.mark.asyncio
async def test_extract_snapshot_uses_home_scoped_command(service_factory):
    """IDE pod extraction must scope to home/agent-host, not the full tarball."""
    from orchestrator.services.ide_session import EXTRACT_HOME_REMOTE_CMD

    svc = service_factory
    svc._snapshot_service.is_available = True
    svc._snapshot_service.download_snapshot = AsyncMock(return_value=True)

    with (
        patch(
            "orchestrator.services.ide_session.stream_extract_snapshot",
            AsyncMock(return_value=(0, b"")),
        ) as mock_extract,
        patch(
            "orchestrator.services.ide_session.resolve_ssh_key_path", return_value="k"
        ),
    ):
        ok = await svc._extract_snapshot_to_k8s_pod("job-0008", "10.0.0.10", 30022)

    assert ok is True
    assert mock_extract.await_args.kwargs["remote_cmd"] == EXTRACT_HOME_REMOTE_CMD


@pytest.mark.asyncio
async def test_extract_rc_nonzero_with_populated_workspace_continues(service_factory):
    """tar noise (rc=2) must not fail the restore when the workspace landed."""
    svc = service_factory
    svc._snapshot_service.is_available = True
    svc._snapshot_service.download_snapshot = AsyncMock(return_value=True)
    svc._workspace_populated = AsyncMock(return_value=True)

    with (
        patch(
            "orchestrator.services.ide_session.stream_extract_snapshot",
            AsyncMock(return_value=(2, b"tar: usr/local/bin/x: Cannot open")),
        ),
        patch(
            "orchestrator.services.ide_session.resolve_ssh_key_path", return_value="k"
        ),
    ):
        ok = await svc._extract_snapshot_to_k8s_pod("job-0009", "10.0.0.10", 30022)

    assert ok is True
    for call in svc._db.merge_ide_session_context.await_args_list:
        assert call.args[1].get("status") != "failed"


@pytest.mark.asyncio
async def test_extract_rc_nonzero_with_empty_workspace_fails(service_factory):
    """A genuinely failed extraction (empty workspace) still fails the session."""
    svc = service_factory
    svc._snapshot_service.is_available = True
    svc._snapshot_service.download_snapshot = AsyncMock(return_value=True)
    svc._workspace_populated = AsyncMock(return_value=False)

    with (
        patch(
            "orchestrator.services.ide_session.stream_extract_snapshot",
            AsyncMock(return_value=(2, b"zstd: corrupt input")),
        ),
        patch(
            "orchestrator.services.ide_session.resolve_ssh_key_path", return_value="k"
        ),
    ):
        ok = await svc._extract_snapshot_to_k8s_pod("job-0010", "10.0.0.10", 30022)

    assert ok is False
    last_ctx = svc._db.merge_ide_session_context.await_args_list[-1]
    assert last_ctx.args[1]["status"] == "failed"


@pytest.mark.asyncio
async def test_gitea_clone_chain_is_idempotent(service_factory):
    """Retries against a pre-populated workspace must not die on remote add."""
    svc = service_factory
    svc._container_provisioner.create_ide_pod = AsyncMock(return_value="10.0.0.10")
    svc._install_and_sync_managed_repository_over_ssh = AsyncMock(return_value=True)
    svc._set_session_context_if_runtime = AsyncMock(return_value=True)

    with patch(
        "orchestrator.services.ide_session.IdeSessionService._wait_for_code_server",
        AsyncMock(return_value=True),
    ):
        ok = await svc._restore_k8s_ide_container(
            "job-0011",
            {"branch_name": "main", "repo_name": "demo/repo"},
            "demo/repo",
            "main",
        )

    assert ok is True
    svc._install_and_sync_managed_repository_over_ssh.assert_awaited_once()

    payload = {
        "version": 1,
        "authority_id": "2fd83ae5-f72c-41db-ae18-02e69d598aef",
        "generation": 1,
        "access_mode": "write",
        "repo_name": "demo",
        "repository_owner": "srw",
        "alias": "srw-repo-2fd83ae5f72c41dbae1802e69d598aef",
        "ssh_host": "srw-gitea",
        "ssh_port": 2222,
        "clone_url": ("ssh://srw-repo-2fd83ae5f72c41dbae1802e69d598aef/srw/demo.git"),
        "public_key_fingerprint": f"SHA256:{'A' * 43}",
        "private_key": "private-material",
    }
    clone_cmd, secret = svc._managed_git_command(
        payload,
        branch="main",
        workspace_path="/home/agent-host/workspace",
        require_existing=False,
    )
    assert "remote set-url origin" in clone_cmd
    assert "private-material" not in clone_cmd
    assert "IdentitiesOnly" not in clone_cmd
    assert bytes(secret) == b"private-material"
    assert "private_key" not in payload
    assert clone_cmd.index("flock -x 9") < clone_cmd.index(
        "Host srw-repo-2fd83ae5f72c41dbae1802e69d598aef"
    )
    assert clone_cmd.index("present") < clone_cmd.index(
        "Host srw-repo-2fd83ae5f72c41dbae1802e69d598aef"
    )


@pytest.mark.asyncio
async def test_local_ide_delivers_repository_key_to_immutable_container_id(
    service_factory,
):
    """A mutable container name is only an assertion, never a key target."""

    svc = service_factory
    container_id = "a" * 64
    process = MagicMock(returncode=0)
    process.stdout.read = AsyncMock(side_effect=[container_id.encode(), b""])
    process.stderr.read = AsyncMock(side_effect=[b""])
    process.wait = AsyncMock(return_value=0)
    svc._find_free_port = AsyncMock(return_value=38080)
    svc._detect_container_runtime = AsyncMock(return_value="podman")
    svc._inspect_container_id = AsyncMock(return_value=container_id)
    svc._managed_repository_payload = AsyncMock(return_value={"private_key": "x"})
    private_key = bytearray(b"private-key")
    svc._managed_git_command = MagicMock(return_value=("git-command", private_key))
    svc._run_secret_stdin_process = AsyncMock(return_value=True)
    svc._wait_for_code_server = AsyncMock(return_value=True)

    with patch(
        "orchestrator.services.ide_session.asyncio.create_subprocess_exec",
        AsyncMock(return_value=process),
    ):
        assert await svc._restore_local_ide_container(
            "job-immutable-id", "demo/repo", "main"
        )

    container_name = "srw-ide-job-immutabl"
    svc._inspect_container_id.assert_awaited_once_with("podman", container_name)
    command, delivered_key = svc._run_secret_stdin_process.await_args.args
    assert command[:4] == ["podman", "exec", "-i", container_id]
    assert container_name not in command
    assert delivered_key is private_key
    assert any(
        call.args[1] == {"container_id": container_id}
        for call in svc._db.merge_ide_session_context.await_args_list
    )


@pytest.mark.asyncio
async def test_local_ide_refuses_name_replacement_before_loading_repository_key(
    service_factory,
):
    """A same-name replacement cannot receive the predecessor's private key."""

    svc = service_factory
    container_id = "a" * 64
    replacement_id = "b" * 64
    process = MagicMock(returncode=0)
    process.stdout.read = AsyncMock(side_effect=[container_id.encode(), b""])
    process.stderr.read = AsyncMock(side_effect=[b""])
    process.wait = AsyncMock(return_value=0)
    svc._find_free_port = AsyncMock(return_value=38080)
    svc._detect_container_runtime = AsyncMock(return_value="podman")
    svc._inspect_container_id = AsyncMock(return_value=replacement_id)
    svc._managed_repository_payload = AsyncMock()
    svc._run_secret_stdin_process = AsyncMock()
    svc._delete_ide_container = AsyncMock(return_value=False)

    with patch(
        "orchestrator.services.ide_session.asyncio.create_subprocess_exec",
        AsyncMock(return_value=process),
    ):
        assert not await svc._restore_local_ide_container(
            "job-replaced-id", "demo/repo", "main"
        )

    svc._managed_repository_payload.assert_not_awaited()
    svc._run_secret_stdin_process.assert_not_awaited()
    svc._delete_ide_container.assert_awaited_once_with(
        "job-replaced-id",
        "srw-ide-job-replaced",
        "container",
        expected_container_id=container_id,
    )


@pytest.mark.asyncio
async def test_snapshot_restore_runs_git_repair_fetch(service_factory):
    """Successful extraction is followed by the best-effort git object refetch."""
    svc = service_factory
    svc._container_provisioner.create_ide_pod = AsyncMock(return_value="10.0.0.10")
    svc._extract_snapshot_to_k8s_pod = AsyncMock(return_value=True)
    svc._repair_git_after_snapshot = AsyncMock()
    svc._seed_ide_profile_for_user = AsyncMock()
    svc._wait_for_code_server = AsyncMock(return_value=True)
    svc._set_session_context_if_runtime = AsyncMock(return_value=True)

    ok = await svc._restore_snapshot_container(
        "job-0012", {"repo_name": "demo/repo", "branch_name": "job/abc"}
    )

    assert ok is True
    svc._repair_git_after_snapshot.assert_awaited_once_with(
        "job-0012",
        ANY,
        "10.0.0.10",
        30022,
        backend="sandbox",
        expected_host_key_fingerprint=(
            "SHA256:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
        ),
        mutation_authority=ANY,
    )


# =============================================================================
# Test: _extract_snapshot_to_vm honest return (C1a)
# =============================================================================
#
# _extract_snapshot_to_vm used to return None on every path (no-service,
# download failure, rc != 0, AND a clean extract), which made a failed
# restore indistinguishable from a successful one. Mirrors the fix already
# applied to workspace_suspension.py's _extract_snapshot.


@pytest.mark.asyncio
async def test_extract_snapshot_to_vm_returns_false_on_download_failure(
    service_factory,
):
    """Missing exact authority refuses before even downloading snapshot bytes."""
    svc = service_factory
    svc._snapshot_service.download_snapshot = AsyncMock(return_value=False)

    ok = await svc._extract_snapshot_to_vm("job-0013", "10.0.0.10", 30022)

    assert ok is False
    svc._snapshot_service.download_snapshot.assert_not_awaited()


@pytest.mark.asyncio
async def test_extract_snapshot_to_vm_returns_false_on_extract_rc_nonzero(
    service_factory,
):
    """A tar/ssh failure (rc != 0) must not be reported as a successful extract."""
    svc = service_factory
    svc._snapshot_service.download_snapshot = AsyncMock(return_value=True)
    authority = svc._container_provisioner.attest_ide_runtime.return_value
    mutation_authority = AsyncMock(return_value=authority)

    with (
        patch(
            "orchestrator.services.ide_session.stream_extract_snapshot",
            AsyncMock(return_value=(2, b"boom")),
        ),
        patch(
            "orchestrator.services.ide_session.resolve_ssh_key_path", return_value="k"
        ),
    ):
        ok = await svc._extract_snapshot_to_vm(
            "job-0014",
            "10.0.0.10",
            30022,
            expected_host_key_fingerprint=authority.ssh_host_key_fingerprint,
            mutation_authority=mutation_authority,
        )

    assert ok is False


@pytest.mark.asyncio
async def test_extract_snapshot_to_vm_returns_true_on_clean_extract(
    service_factory,
):
    """A clean download + unpack is the only path that reports success."""
    svc = service_factory
    svc._snapshot_service.download_snapshot = AsyncMock(return_value=True)
    authority = svc._container_provisioner.attest_ide_runtime.return_value
    mutation_authority = AsyncMock(return_value=authority)
    extract = AsyncMock(return_value=(0, b""))

    with (
        patch(
            "orchestrator.services.ide_session.stream_extract_snapshot",
            extract,
        ),
        patch(
            "orchestrator.services.ide_session.resolve_ssh_key_path", return_value="k"
        ),
    ):
        ok = await svc._extract_snapshot_to_vm(
            "job-0015",
            "10.0.0.10",
            30022,
            expected_host_key_fingerprint=authority.ssh_host_key_fingerprint,
            mutation_authority=mutation_authority,
        )

    assert ok is True
    assert mutation_authority.await_count == 3
    assert extract.await_args.kwargs["expected_host_key_fingerprint"] == (
        authority.ssh_host_key_fingerprint
    )


@pytest.mark.asyncio
async def test_extract_snapshot_to_vm_reused_endpoint_successor_gets_no_bytes(
    service_factory,
):
    """A VM replacement at A's endpoint is rejected before SSH extraction."""
    from orchestrator.services.container_provisioner import WorkspaceRuntimeAttestation

    svc = service_factory
    svc._snapshot_service.download_snapshot = AsyncMock(return_value=True)
    authority_a = svc._container_provisioner.attest_ide_runtime.return_value
    authority_b = WorkspaceRuntimeAttestation(
        backing_id="vm:successor-b",
        workspace_generation="33333333-3333-4333-8333-333333333333",
        runtime_incarnation="44444444-4444-4444-8444-444444444444",
        ssh_host_key_fingerprint=("SHA256:BBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBB"),
        host=authority_a.host,
        pod_ip=authority_a.pod_ip,
        port=authority_a.port,
    )
    mutation_authority = AsyncMock(side_effect=[authority_a, authority_b])
    extract = AsyncMock(return_value=(0, b""))

    with patch(
        "orchestrator.services.ide_session.stream_extract_snapshot",
        extract,
    ):
        ok = await svc._extract_snapshot_to_vm(
            "job-0015",
            authority_a.host,
            authority_a.port,
            expected_host_key_fingerprint=authority_a.ssh_host_key_fingerprint,
            mutation_authority=mutation_authority,
        )

    assert ok is False
    extract.assert_not_awaited()


# =============================================================================
# Test: restore_snapshot_for_resume gates on the extract result (C1a)
# =============================================================================
#
# restore_snapshot_for_resume used to ignore _extract_snapshot_to_vm's return
# value entirely, unconditionally logging "Snapshot restored" and returning
# True — so a resume whose extract failed still reported success and the
# agent resumed on an empty/half-populated tree.


@pytest.mark.asyncio
async def test_restore_snapshot_for_resume_returns_false_when_extract_fails(
    service_factory, caplog
):
    """A failed extract must fail the resume, not silently report success."""
    svc = service_factory
    svc._snapshot_service.is_available = True
    svc._db.get_job = AsyncMock(
        return_value={
            "id": "job-0016",
            "context": {"snapshot": {"status": "available"}},
        }
    )
    svc._extract_snapshot_to_vm = AsyncMock(return_value=False)

    with caplog.at_level(logging.INFO, logger="orchestrator.services.ide_session"):
        result = await svc.restore_snapshot_for_resume("job-0016", "10.0.0.10", 30022)

    assert result is False
    assert "Snapshot restored for job resume" not in caplog.text
    svc._db.get_job.assert_not_awaited()
    svc._extract_snapshot_to_vm.assert_not_awaited()


@pytest.mark.asyncio
async def test_restore_snapshot_for_resume_refuses_even_when_legacy_extract_would_succeed(
    service_factory,
):
    """Public resume cannot mutate a VM before its durable execution claim."""
    svc = service_factory
    svc._snapshot_service.is_available = True
    svc._db.get_job = AsyncMock(
        return_value={
            "id": "job-0017",
            "context": {"snapshot": {"status": "available"}},
        }
    )
    svc._extract_snapshot_to_vm = AsyncMock(return_value=True)

    result = await svc.restore_snapshot_for_resume("job-0017", "10.0.0.10", 30022)

    assert result is False
    svc._db.get_job.assert_not_awaited()
    svc._extract_snapshot_to_vm.assert_not_awaited()


@pytest.mark.asyncio
async def test_live_vm_status_is_unavailable_until_code_server_answers(
    service_factory,
):
    """A routable (same-cluster) VM must not be advertised as an active IDE
    when nothing answers on the code-server port — the proxy would 502."""
    svc = service_factory
    svc._get_job = AsyncMock(
        return_value={
            "id": "job-0018",
            "context": {"vm": {"status": "ready", "ssh_host": "10.42.0.46"}},
        }
    )

    with (
        patch(
            "orchestrator.services.ide_session.orchestrator_can_reach",
            return_value=True,
        ),
        patch.object(
            type(svc), "_wait_for_code_server", AsyncMock(return_value=False)
        ) as probe,
    ):
        result = await svc.get_session_status("job-0018")

    assert result["status"] == "unavailable"
    assert result["code_server_url"] is None
    assert "code-server" in result["error"]
    probe.assert_awaited_once_with("http://10.42.0.46:38080", timeout=ANY)


@pytest.mark.asyncio
async def test_live_vm_status_is_active_when_code_server_answers(
    service_factory, browser_ide_transport_available
):
    svc = service_factory
    svc._get_job = AsyncMock(
        return_value={
            "id": "job-0019",
            "context": {"vm": {"status": "ready", "ssh_host": "10.42.0.46"}},
        }
    )

    with (
        patch(
            "orchestrator.services.ide_session.orchestrator_can_reach",
            return_value=True,
        ),
        patch.object(type(svc), "_wait_for_code_server", AsyncMock(return_value=True)),
    ):
        result = await svc.get_session_status("job-0019")

    assert result["status"] == "active"
    assert result["source"] == "live_vm"
    assert result["code_server_url"]


# =============================================================================
# Browser-transport containment — the advertisement must match the proxy
# =============================================================================
#
# The IDE proxy refuses every browser transport (see services/ide_proxy.py
# ``browser_ide_refusal``). While it does, a job must not be told it has an
# openable IDE, and must not pay to restore one.


@pytest.mark.asyncio
async def test_live_workspace_status_withholds_url_while_contained(
    service_factory, monkeypatch
):
    """A ready workspace resolves normally, then loses only its URL."""
    monkeypatch.delenv("IDE_CREDENTIAL_KEY", raising=False)
    svc = service_factory
    svc._get_job = AsyncMock(
        return_value={
            "id": "job-0020",
            "context": {
                "workspace_container": {"status": "ready", "pod_ip": "10.42.0.9"}
            },
        }
    )

    result = await svc.get_session_status("job-0020")

    assert result["status"] == "unavailable"
    assert result["code_server_url"] is None
    assert result["code"] == "ide_credential_key_unconfigured"
    assert result["error"]
    # The underlying resolution is preserved, not discarded: only the
    # advertisement is withheld.
    assert result["source"] == "live_workspace"


@pytest.mark.asyncio
async def test_start_session_refuses_before_it_can_spend(service_factory, monkeypatch):
    """No job read, no snapshot pull, no VM — the refusal precedes all of it."""
    monkeypatch.delenv("IDE_CREDENTIAL_KEY", raising=False)
    svc = service_factory
    svc._get_job = AsyncMock()

    result = await svc.start_session("job-0021")

    assert result["status"] == "unavailable"
    assert result["code_server_url"] is None
    assert result["code"] == "ide_credential_key_unconfigured"
    svc._get_job.assert_not_awaited()
    svc._db.merge_ide_session_context.assert_not_awaited()


# =============================================================================
# The IDE on an unfinished job wakes its job's own workspace
# =============================================================================
#
# Opening the IDE of a job whose workspace is asleep, being started or held
# asks the job's wake (``wake_job_workspace``); it never builds the IDE's own
# Pod for it, never resumes the agent and never changes the job's status.

WAKE_JOB = "6f1f2a51-58d3-4c55-9a3c-1d6a7c2b9e01"
WAKE_PARENT = "8e7d6c5b-4a39-4281-9f0e-1d2c3b4a5f6e"
WAKE_POD = "0b5a4c1e-4f7e-4e0e-9a51-2c1a3d4e5f60"
WAKE_OTHER_POD = "9d8c7b6a-5f4e-4d3c-8b2a-1f0e9d8c7b6a"
RESTORE_MARKER = "_snapshot_restore_required"

WORKSPACE_RESTORING = {
    "status": "restoring",
    "code_server_url": None,
    "restore_type": "workspace",
    "estimated_seconds": 30,
}
WORKSPACE_HELD = {
    "status": "failed",
    "code_server_url": None,
    "error": "The saved workspace could not be restored. Open the IDE again to retry.",
}
WORKSPACE_ASLEEP = {
    "status": "available",
    "code_server_url": None,
    "snapshot_type": "workspace",
}
WAKE_LEASE = {
    "owner_kind": "job",
    "owner_id": WAKE_JOB,
    "access_kind": "ide",
    "holder": "wake",
    "runtime_incarnation": None,
}
#: The contract ``_upgrade_job_to_vm_internal`` writes.
VM_UPGRADE_CONTRACT = {
    "version": 1,
    "requested_backend": "vm",
    "assigned_backend": "vm",
    "assignment_source": "operator_vm_upgrade",
}
POD_SNAPSHOT = {"status": "available", "source_type": "pod"}


def _ws(status, *, marker=None, provisioner="k8s", **fields):
    projection = {
        "status": status,
        "provisioner": provisioner,
        "_runtime_incarnation": WAKE_POD,
        **fields,
    }
    if marker is not None:
        projection[RESTORE_MARKER] = marker
    return projection


def _asleep(**fields):
    """A workspace a release put to sleep, as the settle leaves it."""
    return _ws(
        "suspended",
        marker=True,
        **{"pod_ip": None, "suspended_at": "2026-12-02T09:30:00+00:00", **fields},
    )


def _hold():
    return {
        "attempts": 5,
        "held": True,
        "held_at": "2026-12-02T11:00:00+00:00",
        "last_error": "restore timed out",
    }


def _open_release(*, seconds_ago=10, phase="captured", pod=WAKE_POD):
    """A release record of ``pod`` (the current Pod), recorded ``seconds_ago``."""
    recorded = datetime.now(timezone.utc) - timedelta(seconds=seconds_ago)
    return {
        "release_id": "4a3b2c1d-0e9f-4a8b-9c7d-6e5f4a3b2c1d",
        "phase": phase,
        "wait_status": "pending_review",
        "episode_id": "6a2b4c8d-1e3f-4a5b-9c7d-8e0f1a2b3c4d",
        "episode_revision": 1,
        "runtime_incarnation": pod,
        "workspace_generation": "9b8a7c6d-5e4f-4a3b-8c2d-1e0f9a8b7c6d",
        "ssh_host_key_fingerprint": "SHA256:" + "R" * 43,
        "recorded_at": recorded.isoformat(),
    }


def _waiting_job(*, status="pending_review", ws=None, **context):
    full = dict(context)
    if ws is not None:
        full["workspace_container"] = ws
    return {
        "id": WAKE_JOB,
        "status": status,
        "assigned_agent_id": None,
        "context": full,
    }


def _subjob_on_its_parents_workspace():
    row = _waiting_job(ws=_asleep(), inherits_parent_workspace=True)
    row["parent_job_id"] = WAKE_PARENT
    return row


def _vm_tier_job(**context):
    """A job after its VM upgrade, with the container it ran in before."""
    row = _waiting_job(
        ws=_asleep(),
        _workspace_contract=VM_UPGRADE_CONTRACT,
        vm={"requested": True, "upgrade_from": "container"},
        **context,
    )
    row["config_override"] = {"workspace": {"backend": "vm"}}
    return row


def _serve(svc, row):
    """The store answers ``row`` (a fresh copy per read) and nothing else."""
    svc._db.get_job = AsyncMock(
        side_effect=lambda job_id: copy.deepcopy(row) if job_id == row["id"] else None
    )


def _store_saw_only_reads(svc):
    """The store was asked for the job and a connection, nothing else.

    ``__bool__`` is ``_get_job``'s ``if not self._db``.
    """
    names = [name for name, _args, _kwargs in svc._db.mock_calls]
    assert names, "the store was never read"
    return all(
        name == "__bool__" or name.startswith(("get_job", "acquire")) for name in names
    )


def _admit_the_ide_pod(svc):
    """Today's path up to the IDE's own Pod, with recorders at its effects."""
    svc._container_provisioner._ide_creation_plan = AsyncMock(
        return_value={"digest": "a" * 64}
    )
    svc._db.begin_managed_ide_restore_attempt = AsyncMock(
        return_value={
            "disposition": "accepted",
            "reservation": {
                "id": IDE_RESERVATION,
                "claim_token": IDE_CLAIM_TOKEN,
                "reservation_generation": 1,
                "desired_manifest_digest": "a" * 64,
            },
        }
    )
    svc._restore_session = AsyncMock()
    svc._restore_snapshot_container = AsyncMock()
    svc._restore_gitea_container = AsyncMock()


@pytest.fixture
def wake_recorders(monkeypatch):
    """The IDE module's wake, lease write and lease read, as recorders.

    ``order`` lists ``(name, kwargs)`` per call; ``live`` is the lease read's
    answer and ``result`` the wake's. ``resets`` is a served row whose hold
    the wake resets with ``retry_held``, as the real wake's
    ``reset_restore_hold`` does.
    """
    import orchestrator.services.ide_session as ide_session_module
    from orchestrator.services.job_workspace_wake import WakeResult, WakeState
    from orchestrator.services.workspace_access_leases import AccessState

    rec = SimpleNamespace(
        order=[], live=False, result=WakeResult(WakeState.WAKING), resets=None
    )

    async def acquire(_pool, **kwargs):
        rec.order.append(("lease", kwargs))
        return "77777777-7777-4777-8777-777777777777"

    async def wake(job_id, **kwargs):
        rec.order.append(("wake", kwargs))
        restore = (rec.resets or {}).get("context", {}).get("workspace_restore")
        if kwargs.get("retry_held") and isinstance(restore, dict):
            restore.update(attempts=0, held=False, held_at=None)
        return rec.result

    async def read(_conn, **kwargs):
        rec.order.append(("read", kwargs))
        return AccessState(live=rec.live, last_access_at=None)

    rec.acquire = AsyncMock(side_effect=acquire)
    rec.wake = AsyncMock(side_effect=wake)
    rec.read = AsyncMock(side_effect=read)
    monkeypatch.setattr(ide_session_module, "acquire_access_lease", rec.acquire)
    monkeypatch.setattr(ide_session_module, "wake_job_workspace", rec.wake)
    monkeypatch.setattr(ide_session_module, "read_access_state_on_conn", rec.read)
    return rec


@pytest.fixture
def wake_service(service_factory, wake_recorders):
    """The IDE service connected with wake dependencies, as the application does."""
    from orchestrator.services.job_workspace_wake import WakeDependencies

    svc = service_factory
    recovery_store = svc._workspace_recovery_store
    svc.connect(
        db=svc._db,
        snapshot_service=svc._snapshot_service,
        vm_provisioner=svc._vm_provisioner,
        gitea_client=None,
        container_provisioner=svc._container_provisioner,
        wake_dependencies=WakeDependencies(
            store=svc._db,
            workspace_suspension=SimpleNamespace(restore=AsyncMock(return_value=True)),
            preflight_timeout_seconds=1800.0,
        ),
    )
    svc._workspace_recovery_store = recovery_store
    # A connection for the lease read; the read itself is a recorder.
    svc._db.acquire = MagicMock()
    return svc


@pytest_asyncio.fixture
async def no_wake_restore_outlives_its_test():
    from orchestrator.services import job_workspace_wake as wake_module

    yield
    left = list(wake_module._restore_tasks.values())
    for task in left:
        task.cancel()
    await asyncio.gather(*left, return_exceptions=True)
    wake_module._restore_tasks.clear()


def _calls(rec, name):
    return [kwargs for called, kwargs in rec.order if called == name]


@pytest.mark.parametrize(
    ("row", "expected"),
    [
        pytest.param(
            _waiting_job(status="completed", ws=_asleep(), workspace_restore=_hold()),
            None,
            id="finished-job",
        ),
        pytest.param(_subjob_on_its_parents_workspace(), None, id="subjob"),
        pytest.param(_vm_tier_job(), None, id="vm-tier"),
        # The predicate holds this one, but not for its old container.
        pytest.param(
            _vm_tier_job(
                workspace_restore={
                    **_hold(),
                    "last_error": "workspace volume is gone",
                    "vm_disk": "disk-1",
                }
            ),
            None,
            id="vm-tier-without-its-disk",
        ),
        pytest.param(
            _waiting_job(ws=_ws("ready", pod_ip="10.0.0.9")), None, id="ready"
        ),
        pytest.param(
            _waiting_job(ws=_ws("ready", marker=True, pod_ip="10.0.0.9")),
            "starting",
            id="ready-marker",
        ),
        pytest.param(
            _waiting_job(ws=_ws("creating", marker=True)),
            "starting",
            id="creating-marker",
        ),
        pytest.param(_waiting_job(ws=_asleep()), "asleep", id="suspended-marker"),
        # A Pod retired for another reason than a release (the older automatic
        # cleanup, the idle Pod release of an installation that keeps the
        # switch off): the workspace is not going to sleep, and the IDE
        # answers as it did before it woke the job's workspace.
        pytest.param(
            _waiting_job(ws=_ws("retiring_process_zero")),
            None,
            id="retiring-for-another-reason",
        ),
        pytest.param(
            _waiting_job(
                ws=_ws("retiring_process_zero"),
                idle_release=_open_release(phase="settling", pod=WAKE_OTHER_POD),
            ),
            None,
            id="retiring-under-a-release-of-another-pod",
        ),
        # A release's admitted settle: the database wrote retiring_process_zero
        # for the record's Pod; the marker comes with the settled suspension.
        pytest.param(
            _waiting_job(
                ws=_ws("retiring_process_zero"),
                idle_release=_open_release(phase="settling"),
            ),
            "starting",
            id="retiring-under-its-release-settle",
        ),
        # A restore whose new Pod was lost, being put back to sleep: the
        # marker stays while the retirement waits for the Pod to stop.
        pytest.param(
            _waiting_job(ws=_ws("retiring_process_zero", marker=True)),
            "starting",
            id="retiring-marker",
        ),
        pytest.param(
            _waiting_job(
                ws=_ws("retiring_process_zero", marker=True),
                idle_release=_open_release(),
            ),
            "starting",
            id="retiring-under-a-release",
        ),
        pytest.param(
            _waiting_job(
                ws=_ws("ready", pod_ip="10.0.0.9"), idle_release=_open_release()
            ),
            None,
            id="ready-under-an-open-release",
        ),
        pytest.param(
            _waiting_job(
                ws=_ws("ready", marker=True, pod_ip="10.0.0.9"),
                workspace_restore=_hold(),
            ),
            "held",
            id="held-ready-marker",
        ),
        # The wake resets a hold only on a Kubernetes workspace record: a hold
        # it can never retry leaves the IDE as it was.
        pytest.param(
            _waiting_job(workspace_restore=_hold()), None, id="held-no-workspace"
        ),
        pytest.param(
            _waiting_job(ws=_asleep(provisioner="docker"), workspace_restore=_hold()),
            None,
            id="held-docker-workspace",
        ),
        pytest.param(
            _waiting_job(ws=_ws("deleted", marker=True), workspace_restore=_hold()),
            "held",
            id="held-deleted-marker",
        ),
        pytest.param(
            _waiting_job(ws=_ws("deleted", marker=True)), None, id="deleted-marker"
        ),
        pytest.param(
            _waiting_job(ws=_ws("restoring")), None, id="restoring-without-marker"
        ),
    ],
)
def test_the_ide_wake_state_follows_the_view_and_the_predicate(row, expected):
    from orchestrator.services.container_lifecycle_view import (
        container_job_lifecycle_view,
    )
    from orchestrator.services.ide_session import ide_workspace_wake_state
    from orchestrator.services.job_workspace_runtime import job_needs_vm
    from orchestrator.services.job_workspace_wake import job_workspace_needs_wake

    if "config_override" in row:
        assert job_needs_vm(row) is True
    if expected is None and row["status"] == "pending_review":
        # None comes from the VM tier, the predicate or the view, never from a guess.
        assert (
            job_needs_vm(row)
            or not job_workspace_needs_wake(row)
            or (container_job_lifecycle_view(row) or {}).get("state")
            in ("releasing", "wake_held")
        )
    if expected == "held":
        # Also for a deleted record with the marker: the start path retries it.
        assert container_job_lifecycle_view(row)["state"] == "wake_held"

    assert ide_workspace_wake_state(row) == expected


@pytest.mark.asyncio
async def test_status_of_a_sleeping_workspace_is_available(
    wake_service, wake_recorders, browser_ide_transport_available
):
    svc = wake_service
    _serve(svc, _waiting_job(ws=_asleep()))

    result = await svc.get_session_status(WAKE_JOB)

    assert result == WORKSPACE_ASLEEP
    assert _calls(wake_recorders, "read") == [
        {"owner_kind": "job", "owner_id": WAKE_JOB}
    ]
    wake_recorders.acquire.assert_not_awaited()
    wake_recorders.wake.assert_not_awaited()
    assert _store_saw_only_reads(svc)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("ws", "restoring"),
    [
        pytest.param(_ws("ready", marker=True, pod_ip="10.0.0.9"), True, id="ready"),
        pytest.param(_ws("creating", marker=True), True, id="creating"),
        pytest.param(_ws("restoring"), False, id="restoring-without-marker"),
    ],
)
async def test_status_of_a_starting_workspace_is_restoring(
    wake_service, wake_recorders, browser_ide_transport_available, ws, restoring
):
    svc = wake_service
    _serve(svc, _waiting_job(ws=ws))

    result = await svc.get_session_status(WAKE_JOB)

    if restoring:
        assert result == WORKSPACE_RESTORING
        wake_recorders.wake.assert_awaited_once()
    else:
        # The view's rule 7: the wake cannot restore it.
        assert result["status"] != "restoring"
        assert result["code_server_url"] is None
        wake_recorders.wake.assert_not_awaited()
        wake_recorders.acquire.assert_not_awaited()


@pytest.mark.asyncio
async def test_status_of_a_held_workspace_is_failed_with_the_reason(
    wake_service, wake_recorders, browser_ide_transport_available
):
    svc = wake_service
    _serve(svc, _waiting_job(ws=_asleep(), workspace_restore=_hold()))

    result = await svc.get_session_status(WAKE_JOB)

    assert result == WORKSPACE_HELD
    wake_recorders.acquire.assert_not_awaited()
    wake_recorders.wake.assert_not_awaited()


@pytest.mark.asyncio
async def test_status_of_a_held_restores_ready_pod_is_not_active(
    wake_service, wake_recorders, browser_ide_transport_available
):
    svc = wake_service
    _serve(
        svc,
        _waiting_job(
            ws=_ws("ready", marker=True, pod_ip="10.0.0.9"),
            workspace_restore=_hold(),
        ),
    )

    result = await svc.get_session_status(WAKE_JOB)

    assert result == WORKSPACE_HELD
    assert result["code_server_url"] is None
    wake_recorders.wake.assert_not_awaited()


@pytest.mark.asyncio
async def test_status_without_the_wake_never_calls_a_pod_under_restore_live(
    service_factory, browser_ide_transport_available
):
    # No wake dependencies: the wake state is not consulted, but a ready Pod
    # with the restore marker is still not the live workspace (the proxy
    # refuses it too).
    svc = service_factory
    _serve(svc, _waiting_job(ws=_ws("ready", marker=True, pod_ip="10.0.0.9")))

    result = await svc.get_session_status(WAKE_JOB)

    assert result["status"] != "active"
    assert result["code_server_url"] is None


@pytest.mark.asyncio
async def test_status_without_the_wake_answers_as_before(
    service_factory, browser_ide_transport_available
):
    svc = service_factory
    _serve(svc, _waiting_job(ws=_asleep(), snapshot=POD_SNAPSHOT))

    result = await svc.get_session_status(WAKE_JOB)

    assert result == {
        "status": "available",
        "code_server_url": None,
        "snapshot_type": "pod",
    }


async def _status_without_the_wake(svc, job_id):
    """The status read of the same service without wake dependencies, which
    answers as before the IDE woke the job's workspace."""
    dependencies = svc._wake_dependencies
    svc._wake_dependencies = None
    try:
        return await svc.get_session_status(job_id)
    finally:
        svc._wake_dependencies = dependencies


@pytest.mark.asyncio
@pytest.mark.parametrize("opened", [False, True], ids=["status", "open"])
@pytest.mark.parametrize(
    ("last_error", "code", "words"),
    [
        ("workspace volume is gone", "volume_missing", "is gone"),
        ("workspace volume was replaced", "volume_replaced", "was replaced"),
    ],
)
async def test_the_ide_of_a_job_whose_storage_is_gone_says_so(
    wake_service,
    wake_recorders,
    browser_ide_transport_available,
    last_error,
    code,
    words,
    opened,
):
    from orchestrator.services.job_workspace_wake import WakeResult, WakeState

    svc = wake_service
    hold = {**_hold(), "last_error": last_error}
    _serve(svc, _waiting_job(ws=_asleep(), workspace_restore=hold))
    wake_recorders.result = WakeResult(WakeState.HELD, last_error)
    svc._container_provisioner.get_settled_workspace_suspension.return_value = {
        "pvc_uid": "a-claim"
    }

    result = await (
        svc.start_session(WAKE_JOB) if opened else svc.get_session_status(WAKE_JOB)
    )

    assert (result["status"], result["code"]) == ("failed", code)
    # Opening the IDE again does not help here.
    assert words in result["error"] and "Open the IDE again" not in result["error"]


@pytest.mark.asyncio
@pytest.mark.parametrize("opened", [False, True], ids=["status", "open"])
@pytest.mark.parametrize(
    ("sleep", "creation", "refusal"),
    [
        ({"pvc_uid": "a-claim"}, None, None),
        ({"pvc_uid": None}, {"pvc_uid": "a-claim"}, "unnamed"),
        # The Pod of an earlier try is still being put back to sleep.
        (None, {"pvc_uid": "a-claim"}, None),
        (None, {"pvc_uid": None}, "unknown"),
        (None, None, "unknown"),
    ],
    ids=["sleep", "sleep without", "restore", "restore without", "nothing"],
)
async def test_the_ide_says_gone_only_of_storage_that_resume_looks_for(
    wake_service,
    wake_recorders,
    browser_ide_transport_available,
    sleep,
    creation,
    refusal,
    opened,
):
    # Without a claim to look for Resume refuses, so the IDE must not send
    # anybody there; it says what Resume says.
    from orchestrator.services.job_controls import _volume_refusal
    from orchestrator.services.job_workspace_wake import WakeResult, WakeState

    svc = wake_service
    last_error = "workspace volume is gone"
    workspace = _asleep()
    hold = {**_hold(), "last_error": last_error}
    _serve(svc, _waiting_job(ws=workspace, workspace_restore=hold))
    wake_recorders.result = WakeResult(WakeState.HELD, last_error)
    read = svc._container_provisioner.get_settled_workspace_suspension
    read.return_value = sleep
    restores = svc._container_provisioner.get_current_workspace_creation_result
    restores.return_value = creation

    result = await (
        svc.start_session(WAKE_JOB) if opened else svc.get_session_status(WAKE_JOB)
    )

    assert result["status"] == "failed"
    if refusal is None:
        assert "goes on from Git" in result["error"]
    else:
        assert result["error"] == _volume_refusal(refusal).detail
        assert "code" not in result
    assert read.await_args.args[0].id == WAKE_JOB
    assert read.await_args.kwargs == {
        "expected_runtime_incarnation": workspace.get("_runtime_incarnation")
    }


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("ws", "lease_live", "context"),
    [
        pytest.param(
            _ws("ready", marker=True, pod_ip="10.0.0.9"), False, {}, id="starting"
        ),
        pytest.param(_ws("creating", marker=True), False, {}, id="starting-creating"),
        pytest.param(_asleep(), True, {}, id="asleep-under-a-live-lease"),
        pytest.param(
            _ws("ready", marker=True, pod_ip="10.0.0.9"),
            False,
            {"workspace_restore": _hold()},
            id="held",
        ),
    ],
)
async def test_a_status_poll_where_the_browser_ide_is_contained_writes_nothing(
    wake_service, wake_recorders, monkeypatch, ws, lease_live, context
):
    # start_session refuses at once on such an installation; the poll must
    # not take a lease and start a restore for an IDE nobody can open.
    monkeypatch.delenv("IDE_CREDENTIAL_KEY", raising=False)
    from orchestrator.services.ide_proxy import contained_ide_status

    assert contained_ide_status() is not None
    svc = wake_service
    row = _waiting_job(ws=ws, **context)
    stored = copy.deepcopy(row)
    _serve(svc, row)
    wake_recorders.live = lease_live

    result = await svc.get_session_status(WAKE_JOB)

    assert wake_recorders.order == []
    wake_recorders.acquire.assert_not_awaited()
    wake_recorders.wake.assert_not_awaited()
    wake_recorders.read.assert_not_awaited()
    assert _store_saw_only_reads(svc)
    assert row == stored
    # What a contained installation answered before the IDE woke the job's
    # workspace: neither the wake's "restoring" nor its held text.
    assert result == {"status": "unavailable", "code_server_url": None}
    assert result == await _status_without_the_wake(svc, WAKE_JOB)
    assert await svc.start_session(WAKE_JOB) == contained_ide_status()
    assert wake_recorders.order == []


def _retired_for_another_reason():
    """A waiting job whose Pod the older automatic cleanup, or the idle Pod
    release of an installation that keeps the switch off, is removing: no
    marker and no release record of that Pod; the snapshot it had stays."""
    return _waiting_job(ws=_ws("retiring_process_zero"), snapshot=POD_SNAPSHOT)


@pytest.mark.asyncio
async def test_status_of_a_workspace_retired_for_another_reason_answers_as_before(
    wake_service, wake_recorders, browser_ide_transport_available
):
    svc = wake_service
    _serve(svc, _retired_for_another_reason())

    result = await svc.get_session_status(WAKE_JOB)

    # Not "restoring": the Cockpit's pollers do not follow an "available"
    # that comes after one once the Pod is deleted.
    assert result == {
        "status": "available",
        "code_server_url": None,
        "snapshot_type": "pod",
    }
    assert result == await _status_without_the_wake(svc, WAKE_JOB)
    assert wake_recorders.order == []
    wake_recorders.acquire.assert_not_awaited()
    wake_recorders.wake.assert_not_awaited()
    assert _store_saw_only_reads(svc)


@pytest.mark.asyncio
async def test_start_on_a_workspace_retired_for_another_reason_prepares_the_ide_pod(
    wake_service, wake_recorders, browser_ide_transport_available
):
    svc = wake_service
    _serve(svc, _retired_for_another_reason())
    _admit_the_ide_pod(svc)

    result = await svc.start_session(WAKE_JOB)
    await asyncio.sleep(0)

    # The IDE's own Pod, as before the IDE woke the job's workspace.
    assert result["status"] == "restoring"
    assert result.get("restore_type") != "workspace"
    assert wake_recorders.order == []
    wake_recorders.acquire.assert_not_awaited()
    wake_recorders.wake.assert_not_awaited()
    svc._db.begin_managed_ide_restore_attempt.assert_awaited_once()
    svc._restore_session.assert_awaited_once()


@pytest.mark.asyncio
async def test_start_on_a_sleeping_workspace_wakes_it(
    wake_service, wake_recorders, browser_ide_transport_available
):
    svc = wake_service
    row = _waiting_job(ws=_asleep(), snapshot=POD_SNAPSHOT)
    stored = copy.deepcopy(row)
    _serve(svc, row)
    _admit_the_ide_pod(svc)

    result = await svc.start_session(WAKE_JOB)
    await asyncio.sleep(0)

    assert result == WORKSPACE_RESTORING
    assert result["restore_type"] == "workspace"
    wake_recorders.wake.assert_awaited_once_with(
        WAKE_JOB, dependencies=svc._wake_dependencies, retry_held=True
    )
    assert [name for name, _ in wake_recorders.order if name != "read"] == [
        "lease",
        "wake",
    ]
    assert _calls(wake_recorders, "lease") == [WAKE_LEASE]
    # Not the IDE's own Pod: no admission, no snapshot or Gitea restore.
    svc._db.begin_managed_ide_restore_attempt.assert_not_awaited()
    svc._container_provisioner._ide_creation_plan.assert_not_awaited()
    svc._restore_session.assert_not_awaited()
    svc._restore_snapshot_container.assert_not_awaited()
    svc._restore_gitea_container.assert_not_awaited()
    # The agent is not resumed: the store was only read, the job is as it was.
    assert _store_saw_only_reads(svc)
    assert row == stored
    assert (row["status"], row["assigned_agent_id"]) == ("pending_review", None)


@pytest.mark.asyncio
async def test_start_on_a_held_workspace_retries_it(
    wake_service, wake_recorders, browser_ide_transport_available
):
    svc = wake_service
    _serve(
        svc,
        _waiting_job(
            ws=_ws("ready", marker=True, pod_ip="10.0.0.9"),
            workspace_restore=_hold(),
            snapshot=POD_SNAPSHOT,
        ),
    )
    _admit_the_ide_pod(svc)

    result = await svc.start_session(WAKE_JOB)

    assert result == WORKSPACE_RESTORING
    # The status read before it answered the hold and woke nothing.
    wake_recorders.wake.assert_awaited_once_with(
        WAKE_JOB, dependencies=svc._wake_dependencies, retry_held=True
    )
    assert _calls(wake_recorders, "lease") == [WAKE_LEASE]
    svc._db.begin_managed_ide_restore_attempt.assert_not_awaited()
    assert _store_saw_only_reads(svc)


@pytest.mark.asyncio
@pytest.mark.parametrize("state", ["releasing", "held", "ready"])
async def test_start_answers_what_the_wake_answers(
    wake_service, wake_recorders, browser_ide_transport_available, state
):
    from orchestrator.services.job_workspace_wake import WakeResult, WakeState

    svc = wake_service
    _serve(svc, _waiting_job(ws=_asleep(), snapshot=POD_SNAPSHOT))
    _admit_the_ide_pod(svc)
    wake_recorders.result = WakeResult(WakeState(state), "restore timed out")
    svc.get_session_status = AsyncMock(
        side_effect=[
            WORKSPACE_ASLEEP,
            {"status": "active", "code_server_url": "https://ide.invalid"},
        ]
    )

    result = await svc.start_session(WAKE_JOB)

    expected = {
        "releasing": WORKSPACE_RESTORING,
        "held": WORKSPACE_HELD,
        "ready": {"status": "active", "code_server_url": "https://ide.invalid"},
    }[state]
    assert result == expected
    # READY reads the status again, through the advertisement check.
    assert svc.get_session_status.await_count == (2 if state == "ready" else 1)
    svc._db.begin_managed_ide_restore_attempt.assert_not_awaited()
    svc._restore_session.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("row", "reason"),
    [
        pytest.param(
            _waiting_job(ws=_asleep(), snapshot=POD_SNAPSHOT),
            "job ended",
            id="asleep",
        ),
        # Resume's hold reset happens in the wake, which then finds the
        # workspace gone: the IDE prepares its own Pod, without the held text.
        pytest.param(
            _waiting_job(
                ws=_ws("deleted", marker=True),
                workspace_restore=_hold(),
                snapshot=POD_SNAPSHOT,
            ),
            "deleted",
            id="held-and-deleted",
        ),
    ],
)
async def test_start_falls_back_to_the_ide_pod_when_the_wake_cannot_restore(
    wake_service, wake_recorders, browser_ide_transport_available, caplog, row, reason
):
    from orchestrator.services.job_workspace_wake import WakeResult, WakeState

    svc = wake_service
    _serve(svc, row)
    _admit_the_ide_pod(svc)
    wake_recorders.result = WakeResult(WakeState.UNAVAILABLE, reason)
    wake_recorders.resets = row
    status_reads = AsyncMock(wraps=svc.get_session_status)
    svc.get_session_status = status_reads
    caplog.set_level(logging.INFO, logger="orchestrator.services.ide_session")

    result = await svc.start_session(WAKE_JOB)
    await asyncio.sleep(0)

    assert result["status"] == "restoring"
    assert result.get("restore_type") != "workspace"
    assert WORKSPACE_HELD["error"] not in str(result)
    wake_recorders.wake.assert_awaited_once_with(
        WAKE_JOB, dependencies=svc._wake_dependencies, retry_held=True
    )
    # Today's path starts from the status read again after the wake.
    assert status_reads.await_count == 2
    svc._db.begin_managed_ide_restore_attempt.assert_awaited_once()
    svc._restore_session.assert_awaited_once()
    infos = [
        record
        for record in caplog.records
        if record.name == "orchestrator.services.ide_session"
        and record.levelno == logging.INFO
        and WAKE_JOB in record.getMessage()
    ]
    assert len(infos) == 1
    assert reason in infos[0].getMessage()


@pytest.mark.asyncio
async def test_two_starts_wake_once(
    wake_service,
    wake_recorders,
    browser_ide_transport_available,
    no_wake_restore_outlives_its_test,
    monkeypatch,
):
    import orchestrator.services.ide_session as ide_session_module
    from orchestrator.services import job_workspace_wake as wake_module

    # The real wake, with a fake suspension whose restore waits.
    monkeypatch.setattr(
        ide_session_module, "wake_job_workspace", wake_module.wake_job_workspace
    )
    svc = wake_service
    row = _waiting_job(ws=_asleep(), snapshot=POD_SNAPSHOT)
    reads = []

    async def get_job(job_id):
        # Each read yields, so the two starts interleave: both have read the
        # sleeping row before either wake starts a restore.
        reads.append(job_id)
        await asyncio.sleep(0)
        return copy.deepcopy(row)

    svc._db.get_job = AsyncMock(side_effect=get_job)
    _admit_the_ide_pod(svc)
    entered = asyncio.Event()
    release = asyncio.Event()

    async def restore(_owner):
        entered.set()
        await release.wait()
        return True

    suspension = svc._wake_dependencies.workspace_suspension
    suspension.restore = AsyncMock(side_effect=restore)

    first, second = await asyncio.gather(
        svc.start_session(WAKE_JOB), svc.start_session(WAKE_JOB)
    )
    await asyncio.wait_for(entered.wait(), timeout=5)
    await asyncio.sleep(0)

    assert first == WORKSPACE_RESTORING
    assert second == WORKSPACE_RESTORING
    assert suspension.restore.await_count == 1
    assert len(_calls(wake_recorders, "lease")) == 2
    # Status, start and wake each read the row once per start.
    assert len(reads) == 6
    svc._db.begin_managed_ide_restore_attempt.assert_not_awaited()
    release.set()


@pytest.mark.asyncio
async def test_start_on_a_finished_job_still_builds_the_ide_pod(
    wake_service, wake_recorders, browser_ide_transport_available
):
    svc = wake_service
    _serve(
        svc,
        _waiting_job(
            status="completed",
            ws=_asleep(),
            workspace_restore=_hold(),
            snapshot=POD_SNAPSHOT,
        ),
    )
    _admit_the_ide_pod(svc)

    result = await svc.start_session(WAKE_JOB)
    await asyncio.sleep(0)

    assert result["status"] == "restoring"
    assert result["snapshot_type"] == "pod"
    svc._db.begin_managed_ide_restore_attempt.assert_awaited_once()
    svc._restore_session.assert_awaited_once()
    wake_recorders.wake.assert_not_awaited()
    wake_recorders.acquire.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "ws",
    [
        pytest.param(None, id="no-workspace"),
        pytest.param(_asleep(provisioner="docker"), id="docker"),
    ],
)
async def test_start_on_a_job_without_a_k8s_workspace_is_unchanged(
    wake_service, wake_recorders, browser_ide_transport_available, ws
):
    svc = wake_service
    _serve(svc, _waiting_job(ws=ws, snapshot=POD_SNAPSHOT))
    _admit_the_ide_pod(svc)

    result = await svc.start_session(WAKE_JOB)
    await asyncio.sleep(0)

    assert result == {
        "status": "restoring",
        "snapshot_type": "pod",
        "estimated_seconds": 30,
    }
    svc._db.begin_managed_ide_restore_attempt.assert_awaited_once()
    wake_recorders.wake.assert_not_awaited()
    wake_recorders.acquire.assert_not_awaited()
    wake_recorders.read.assert_not_awaited()


@pytest.mark.asyncio
async def test_each_status_poll_while_starting_extends_the_wake_lease(
    wake_service, wake_recorders, browser_ide_transport_available
):
    svc = wake_service
    _serve(svc, _waiting_job(ws=_ws("creating", marker=True)))

    first = await svc._resolve_session_status(WAKE_JOB)
    second = await svc._resolve_session_status(WAKE_JOB)

    assert first == second == WORKSPACE_RESTORING
    assert _calls(wake_recorders, "lease") == [WAKE_LEASE, WAKE_LEASE]
    assert wake_recorders.wake.await_count == 2
    for call in wake_recorders.wake.await_args_list:
        assert call.args == (WAKE_JOB,)
        assert call.kwargs == {"dependencies": svc._wake_dependencies, "inline": False}
    assert [name for name, _ in wake_recorders.order] == [
        "lease",
        "wake",
        "lease",
        "wake",
    ]


@pytest.mark.asyncio
async def test_a_poll_after_the_workspace_fell_asleep_again_wakes_it(
    wake_service, wake_recorders, browser_ide_transport_available
):
    svc = wake_service
    _serve(svc, _waiting_job(ws=_asleep()))
    wake_recorders.live = True

    result = await svc.get_session_status(WAKE_JOB)

    assert result == WORKSPACE_RESTORING
    wake_recorders.wake.assert_awaited_once_with(
        WAKE_JOB, dependencies=svc._wake_dependencies, inline=False
    )
    assert _calls(wake_recorders, "lease") == [WAKE_LEASE]


@pytest.mark.asyncio
async def test_a_poll_of_a_sleeping_workspace_nobody_opened_wakes_nothing(
    wake_service, wake_recorders, browser_ide_transport_available
):
    svc = wake_service
    _serve(svc, _waiting_job(ws=_asleep()))
    wake_recorders.live = False

    result = await svc.get_session_status(WAKE_JOB)

    assert result == WORKSPACE_ASLEEP
    wake_recorders.wake.assert_not_awaited()
    wake_recorders.acquire.assert_not_awaited()
    assert _store_saw_only_reads(svc)


@pytest.mark.asyncio
async def test_a_failing_lease_or_wake_never_changes_the_ide_answer(
    wake_service, wake_recorders, browser_ide_transport_available, caplog
):
    svc = wake_service
    _serve(svc, _waiting_job(ws=_asleep()))
    wake_recorders.read.side_effect = RuntimeError("store down")
    wake_recorders.acquire.side_effect = RuntimeError("store down")
    wake_recorders.wake.side_effect = RuntimeError("store down")
    caplog.set_level(logging.WARNING, logger="orchestrator.services.ide_session")

    polled = await svc.get_session_status(WAKE_JOB)
    poll_warnings = len(caplog.records)
    started = await svc.start_session(WAKE_JOB)

    # A lease read that fails counts as no live lease.
    assert polled == WORKSPACE_ASLEEP
    assert started == WORKSPACE_RESTORING
    warnings = [
        record
        for record in caplog.records
        if record.name == "orchestrator.services.ide_session"
        and record.levelno == logging.WARNING
    ]
    # One per failure: the poll's lease read; the start's own poll's lease
    # read, its lease write and its wake.
    assert poll_warnings == 1
    assert len(warnings) == 4
    assert all(record.exc_info is None for record in warnings)


@pytest.mark.asyncio
async def test_a_failing_lease_write_still_wakes_a_starting_workspace(
    wake_service, wake_recorders, browser_ide_transport_available
):
    svc = wake_service
    _serve(svc, _waiting_job(ws=_ws("ready", marker=True, pod_ip="10.0.0.9")))
    wake_recorders.acquire.side_effect = RuntimeError("store down")

    result = await svc.get_session_status(WAKE_JOB)

    assert result == WORKSPACE_RESTORING
    wake_recorders.wake.assert_awaited_once()


IDE_POD_URL = f"https://ide.invalid/api/ide/{WAKE_JOB}/proxy/"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "ws",
    [
        pytest.param(None, id="no-workspace"),
        pytest.param(_asleep(provisioner="docker"), id="docker"),
    ],
)
async def test_a_hold_without_a_kubernetes_workspace_leaves_the_ide_as_it_was(
    wake_service, wake_recorders, browser_ide_transport_available, ws
):
    # The wake can never retry such a hold (it answers "no Kubernetes
    # workspace" before its hold reset), so the IDE does not show it.
    svc = wake_service
    row = _waiting_job(ws=ws, workspace_restore=_hold(), snapshot=POD_SNAPSHOT)
    _serve(svc, row)
    _admit_the_ide_pod(svc)

    async def admit(job_id, *, proposed_context, **_kwargs):
        # The database commits the IDE's own intent.
        row["context"]["ide_session"] = dict(proposed_context)
        return {
            "disposition": "accepted",
            "reservation": {
                "id": IDE_RESERVATION,
                "claim_token": IDE_CLAIM_TOKEN,
                "reservation_generation": 1,
                "desired_manifest_digest": "a" * 64,
            },
        }

    svc._db.begin_managed_ide_restore_attempt = AsyncMock(side_effect=admit)

    polled = await svc.get_session_status(WAKE_JOB)
    started = await svc.start_session(WAKE_JOB)
    await asyncio.sleep(0)

    assert polled == {
        "status": "available",
        "code_server_url": None,
        "snapshot_type": "pod",
    }
    assert started == {
        "status": "restoring",
        "snapshot_type": "pod",
        "estimated_seconds": 30,
    }
    svc._db.begin_managed_ide_restore_attempt.assert_awaited_once()
    svc._restore_session.assert_awaited_once()
    wake_recorders.wake.assert_not_awaited()
    wake_recorders.acquire.assert_not_awaited()

    # Later polls show the IDE's own Pod: restoring, then active.
    while_restoring = await svc.get_session_status(WAKE_JOB)
    row["context"]["ide_session"].update(
        status="active",
        code_server_url=IDE_POD_URL,
        _runtime_incarnation=IDE_RUNTIME,
    )
    once_ready = await svc.get_session_status(WAKE_JOB)

    assert while_restoring["status"] == "restoring"
    assert while_restoring["restore_type"] == "k8s_container"
    assert once_ready["status"] == "active"
    assert once_ready["code_server_url"] == IDE_POD_URL
    for answer in (polled, started, while_restoring, once_ready):
        assert WORKSPACE_HELD["error"] not in str(answer)


@pytest.mark.asyncio
async def test_after_an_unavailable_wake_an_active_ide_session_is_answered_active(
    wake_service, wake_recorders, browser_ide_transport_available, caplog
):
    from orchestrator.services.job_workspace_wake import WakeResult, WakeState

    svc = wake_service
    row = _waiting_job(
        ws=_ws("deleted", marker=True),
        workspace_restore=_hold(),
        snapshot=POD_SNAPSHOT,
        ide_session={
            "status": "active",
            "restore_type": "k8s_container",
            "source": "snapshot",
            "snapshot_type": "pod",
            "container_name": f"ide-{WAKE_JOB[:12]}",
            "_runtime_incarnation": IDE_RUNTIME,
            "code_server_url": IDE_POD_URL,
            "started_at": "2026-12-03T10:00:00+00:00",
        },
    )
    _serve(svc, row)
    _admit_the_ide_pod(svc)
    # The database admits no second IDE intent while this one exists.
    svc._db.begin_managed_ide_restore_attempt = AsyncMock(
        return_value={"disposition": "held"}
    )
    # The wake resets the hold, then finds the workspace gone.
    wake_recorders.result = WakeResult(WakeState.UNAVAILABLE, "deleted")
    wake_recorders.resets = row
    caplog.set_level(logging.INFO, logger="orchestrator.services.ide_session")

    before = await svc.get_session_status(WAKE_JOB)
    result = await svc.start_session(WAKE_JOB)
    await asyncio.sleep(0)

    assert before == WORKSPACE_HELD
    assert result["status"] == "active"
    assert result["code_server_url"] == IDE_POD_URL
    assert "IDE restore admission is unavailable" not in str(result)
    wake_recorders.wake.assert_awaited_once_with(
        WAKE_JOB, dependencies=svc._wake_dependencies, retry_held=True
    )
    svc._db.begin_managed_ide_restore_attempt.assert_not_awaited()
    svc._restore_session.assert_not_awaited()
    infos = [
        record
        for record in caplog.records
        if record.name == "orchestrator.services.ide_session"
        and record.levelno == logging.INFO
        and WAKE_JOB in record.getMessage()
    ]
    assert len(infos) == 1


# =============================================================================
# The IDE's own restore stops, and a .git folder without objects is repaired
# =============================================================================

IDE_JOB = "5d4c3b2a-1f0e-4d9c-8b7a-6f5e4d3c2b1a"
IDE_RESTORE_GAVE_UP = (
    "The IDE could not be prepared from the saved workspace. Open it again to retry."
)


def _ide_pod_job(**ide_session):
    """A finished job whose IDE Pod B is created (its receipt settled) and is
    being prepared from the job's repository."""
    return {
        "id": IDE_JOB,
        "status": "completed",
        "repo_name": "demo/repo",
        "branch_name": "main",
        "context": {
            "ide_session": {
                "status": "restoring",
                "source": "gitea",
                "snapshot_type": "gitea",
                "restore_type": "k8s_container",
                "pod_ip": "10.0.0.10",
                "_runtime_incarnation": IDE_RUNTIME,
                "_creation_reservation_id": IDE_RESERVATION,
                "_creation_claim_token": str(IDE_CLAIM_TOKEN),
                **ide_session,
            }
        },
    }


class _IdeRow:
    """The job row the IDE service reads, and every ``ide_session`` write.

    A write lands only while the Pod UID it names is current, as
    ``merge_ide_session_context_if_runtime`` does. The IDE's restore record
    is served from ``records``.
    """

    def __init__(self, svc, records, row):
        self.row = row
        self.records = records
        self.writes: list[dict] = []
        svc._db.get_job = AsyncMock(side_effect=self.get_job)
        svc._set_session_context_if_runtime = AsyncMock(side_effect=self.merge)

    @property
    def session(self) -> dict:
        return self.row["context"]["ide_session"]

    async def get_job(self, job_id):
        if job_id != self.row["id"]:
            return None
        served = copy.deepcopy(self.row)
        record = self.records.of(job_id)
        if record is not None:
            served["context"]["ide_restore"] = record
        return served

    async def merge(self, job_id, updates, *, expected_runtime_incarnation):
        if (
            job_id != self.row["id"]
            or self.session.get("_runtime_incarnation") != expected_runtime_incarnation
        ):
            return False
        self.writes.append(dict(updates))
        self.session.update(updates)
        return True


def _settled_ide_attempt():
    """The background pass's row for the job's settled IDE creation."""
    return {
        "id": IDE_RESERVATION,
        "owner_id": IDE_JOB,
        "reservation_generation": 9,
        "claim_token": IDE_CLAIM_TOKEN,
        "desired_manifest_digest": "a" * 64,
        "lifecycle_fingerprint": {},
        "runtime_incarnation": UUID(IDE_RUNTIME),
        "result_kind": "settled",
    }


async def _ide_pass(svc, source="gitea", snapshot_type="gitea"):
    """One pass of the IDE's own restore on Pod B, as the background pass
    schedules it."""
    await svc._restore_session(
        IDE_JOB,
        await svc._get_job(IDE_JOB),
        source,
        8,
        "16Gi",
        restore_context={"snapshot_type": snapshot_type},
        expected_restore_runtime=IDE_RUNTIME,
    )


@pytest.mark.asyncio
async def test_ide_restore_stops_after_the_attempt_limit(
    service_factory, ide_restore_records, monkeypatch
):
    monkeypatch.setenv("CONTAINER_RESTORE_MAX_ATTEMPTS", "3")
    svc = service_factory
    ide = _IdeRow(svc, ide_restore_records, _ide_pod_job())
    svc._install_and_sync_managed_repository_over_ssh = AsyncMock(return_value=False)

    for _ in range(3):
        await _ide_pass(svc)

    assert ide.session["status"] == "failed"
    assert ide.session["error"] == IDE_RESTORE_GAVE_UP
    record = ide_restore_records.of(IDE_JOB)
    assert (record["attempts"], record["held"], record["last_error"]) == (
        3,
        True,
        "IDE restore failed",
    )
    # The workspace's own record is not the IDE's.
    assert ide_restore_records.of(IDE_JOB, "workspace_restore") is None
    # The first two passes left B restoring for the next one; only the third
    # wrote the held text, after its last step.
    assert [write["status"] for write in ide.writes] == [
        "restoring",
        "restoring",
        "restoring",
        "failed",
    ]
    provisioner = svc._container_provisioner
    assert provisioner.claim_ide_restore_work.await_count == 3
    assert provisioner.release_ide_restore_work.await_count == 3
    provisioner.complete_ide_restore_work.assert_not_awaited()

    svc._db.list_pending_ide_restore_attempts = AsyncMock(
        return_value=[_settled_ide_attempt()]
    )
    assert await svc.reconcile_pending_ide_restore_attempts(limit=1) == 0
    # Nor when the held text did not land and B still reads restoring.
    ide.session["status"] = "restoring"
    assert await svc.reconcile_pending_ide_restore_attempts(limit=1) == 0
    assert svc._restore_tasks == {}
    assert provisioner.claim_ide_restore_work.await_count == 3


@pytest.mark.asyncio
async def test_opening_the_ide_again_retries(
    service_factory, ide_restore_records, browser_ide_transport_available, monkeypatch
):
    monkeypatch.setenv("CONTAINER_RESTORE_MAX_ATTEMPTS", "3")
    svc = service_factory
    ide = _IdeRow(svc, ide_restore_records, _ide_pod_job())
    svc._install_and_sync_managed_repository_over_ssh = AsyncMock(return_value=False)
    for _ in range(3):
        await _ide_pass(svc)
    assert (await svc.get_session_status(IDE_JOB))["error"] == IDE_RESTORE_GAVE_UP
    del ide_restore_records.calls[:]

    answer = await svc.start_session(IDE_JOB)
    await svc._restore_tasks[IDE_JOB]

    assert answer == {
        "status": "restoring",
        "snapshot_type": "gitea",
        "estimated_seconds": 45,
    }
    # The hold was reset before the new attempt read it; that attempt ran and
    # was counted from zero.
    assert ide_restore_records.calls == [
        ("reset", IDE_JOB, "ide_restore"),
        ("read", IDE_JOB, "ide_restore"),
        ("attempt", IDE_JOB, "ide_restore"),
    ]
    assert svc._install_and_sync_managed_repository_over_ssh.await_count == 4
    record = ide_restore_records.of(IDE_JOB)
    assert (record["attempts"], record["held"], record["held_at"]) == (1, False, None)
    assert ide.session["status"] == "restoring"
    assert ide.session["error"] is None


@pytest.mark.asyncio
@pytest.mark.parametrize("status_read", ["as-stored", "before-the-hold"])
async def test_a_start_on_a_restoring_row_under_a_hold_resets_it_and_restores(
    service_factory,
    ide_restore_records,
    browser_ide_transport_available,
    status_read,
):
    """The held text did not land: B still reads ``restoring`` under a hold.

    ``as-stored``: the status read answers the hold, so the start goes on to a
    new attempt. ``before-the-hold``: the status read answered before the hold
    (a count between the start's two reads), so the start takes its
    ``restoring`` branch and replays B; the hold is reset before either.
    """
    svc = service_factory
    ide_restore_records.records[(IDE_JOB, "ide_restore")] = {
        "attempts": 5,
        "last_error": "IDE restore failed",
        "held": True,
        "held_at": "2026-12-03T12:00:00+00:00",
    }
    ide = _IdeRow(svc, ide_restore_records, _ide_pod_job())
    svc._install_and_sync_managed_repository_over_ssh = AsyncMock(return_value=False)
    read_before_the_hold = {
        "status": "restoring",
        "code_server_url": None,
        "estimated_seconds": 45,
        "started_at": None,
        "restore_type": "k8s_container",
    }
    if status_read == "before-the-hold":
        svc.get_session_status = AsyncMock(return_value=read_before_the_hold)

    answer = await svc.start_session(IDE_JOB)
    await svc._restore_tasks[IDE_JOB]

    if status_read == "as-stored":
        # Not the restoring branch: a new attempt on B's receipt.
        assert answer == {
            "status": "restoring",
            "snapshot_type": "gitea",
            "estimated_seconds": 45,
        }
    else:
        # The restoring branch answers what it read and replays B.
        assert answer == read_before_the_hold
    assert ide_restore_records.calls == [
        ("reset", IDE_JOB, "ide_restore"),
        ("read", IDE_JOB, "ide_restore"),
        ("attempt", IDE_JOB, "ide_restore"),
    ]
    svc._install_and_sync_managed_repository_over_ssh.assert_awaited_once()
    record = ide_restore_records.of(IDE_JOB)
    assert (record["attempts"], record["held"], record["held_at"]) == (1, False, None)
    assert ide.session["status"] == "restoring"


IDE_RESTORE_HELD_ANSWER = {
    "status": "failed",
    "code_server_url": None,
    "error": IDE_RESTORE_GAVE_UP,
}


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("records", "workspace_restore", "expected"),
    [
        pytest.param(
            {"attempts": 5, "held": True}, None, "held", id="the-ides-own-hold"
        ),
        pytest.param(
            {"attempts": 2, "held": False}, None, "restoring", id="counted-not-held"
        ),
        pytest.param(None, None, "restoring", id="no-record"),
        pytest.param(
            None,
            {"attempts": 5, "held": True},
            "restoring",
            id="only-the-workspaces-hold",
        ),
    ],
)
async def test_status_of_a_restoring_ide_under_a_hold_is_the_held_answer(
    service_factory,
    ide_restore_records,
    browser_ide_transport_available,
    records,
    workspace_restore,
    expected,
):
    svc = service_factory
    if records is not None:
        ide_restore_records.records[(IDE_JOB, "ide_restore")] = {
            "last_error": "IDE restore failed",
            "held_at": None,
            **records,
        }
    row = _ide_pod_job()
    if workspace_restore is not None:
        row["context"]["workspace_restore"] = workspace_restore
    _IdeRow(svc, ide_restore_records, row)

    status = await svc.get_session_status(IDE_JOB)

    if expected == "held":
        assert status == IDE_RESTORE_HELD_ANSWER
    else:
        assert status["status"] == "restoring"
        assert IDE_RESTORE_GAVE_UP not in str(status)


@pytest.mark.asyncio
async def test_a_restore_whose_publication_is_refused_is_counted(
    service_factory, ide_restore_records, monkeypatch
):
    monkeypatch.setenv("CONTAINER_RESTORE_MAX_ATTEMPTS", "3")
    svc = service_factory
    ide = _IdeRow(svc, ide_restore_records, _ide_pod_job())
    svc._install_and_sync_managed_repository_over_ssh = AsyncMock(return_value=True)
    svc._wait_for_code_server = AsyncMock(return_value=True)
    provisioner = svc._container_provisioner
    provisioner.complete_ide_restore_work = AsyncMock(return_value=False)

    for _ in range(3):
        await _ide_pass(svc)

    # Each pass restored B and tried to publish it twice; none was published.
    assert svc._install_and_sync_managed_repository_over_ssh.await_count == 3
    assert provisioner.complete_ide_restore_work.await_count == 6
    record = ide_restore_records.of(IDE_JOB)
    assert (record["attempts"], record["held"], record["last_error"]) == (
        3,
        True,
        "IDE restore failed",
    )
    assert [write["status"] for write in ide.writes] == [
        "restoring",
        "restoring",
        "restoring",
        "failed",
    ]
    assert ide.session["error"] == IDE_RESTORE_GAVE_UP
    assert provisioner.release_ide_restore_work.await_count == 3

    svc._db.list_pending_ide_restore_attempts = AsyncMock(
        return_value=[_settled_ide_attempt()]
    )
    assert await svc.reconcile_pending_ide_restore_attempts(limit=1) == 0
    ide.session["status"] = "restoring"
    assert await svc.reconcile_pending_ide_restore_attempts(limit=1) == 0
    assert svc._restore_tasks == {}
    assert provisioner.claim_ide_restore_work.await_count == 3


@pytest.mark.asyncio
async def test_the_pass_that_reaches_the_hold_ends_failed(
    service_factory, ide_restore_records, monkeypatch
):
    monkeypatch.setenv("CONTAINER_RESTORE_MAX_ATTEMPTS", "1")
    svc = service_factory
    row = _ide_pod_job(source="snapshot", snapshot_type="pod")
    row["context"]["snapshot"] = {"status": "available", "source_type": "pod"}
    ide = _IdeRow(svc, ide_restore_records, row)
    svc._snapshot_service.is_available = True
    svc._snapshot_service.download_snapshot = AsyncMock(return_value=False)
    svc._install_and_sync_managed_repository_over_ssh = AsyncMock(return_value=False)

    await _ide_pass(svc, "snapshot", "pod")

    # The snapshot step fails and says so, the Gitea fallback starts over,
    # and the count, written last, has the last word.
    assert [(write["status"], write.get("error")) for write in ide.writes] == [
        ("restoring", None),
        ("failed", "Failed to download snapshot"),
        ("restoring", None),
        ("failed", IDE_RESTORE_GAVE_UP),
    ]
    assert ide.session["status"] == "failed"
    assert ide_restore_records.of(IDE_JOB)["held"] is True


IDE_FILES = b"the job's files"
IDE_STORE_AWAY = (
    "The saved files cannot be reached right now. Open the IDE again in a minute "
    "to retry."
)


class _SavedFiles(FakeS3):
    """The store with the archive of ``IDE_JOB``. ``refuses`` is the answer to a read
    of ``refused`` (the end of its key), as often as ``times``."""

    refuses: Exception | None = None
    refused = ""
    times = 99

    def __init__(self, *, digest=None):
        super().__init__()
        self.prefix = f"jobs/{IDE_JOB}/"
        self.store[self.prefix + "env.tar.zst"] = IDE_FILES
        manifest = {
            "strict_terminal": True,
            "size_compressed_bytes": len(IDE_FILES),
            "sha256_compressed": digest or hashlib.sha256(IDE_FILES).hexdigest(),
        }
        self.store[self.prefix + "manifest.json"] = json.dumps(manifest).encode()

    def get_object(self, Bucket, Key):
        if self.refuses is not None and Key.endswith(self.refused) and self.times:
            self.times -= 1
            raise self.refuses
        return super().get_object(Bucket, Key)


class _BreaksOffInTheMiddle(_SavedFiles):
    def get_object(self, Bucket, Key):
        found = super().get_object(Bucket, Key)
        if Key.endswith("env.tar.zst"):
            parts = iter([IDE_FILES[:4]])

            def read(_size):
                for part in parts:
                    return part
                raise IncompleteReadError(actual_bytes=4, expected_bytes=15)

            found["Body"] = SimpleNamespace(read=read)
        return found


def _ide_with_saved_files(svc, records, monkeypatch, store):
    """An ended job with a snapshot and a repository. Its IDE Pod is there."""
    row = _ide_pod_job(source="snapshot", snapshot_type="pod")
    row["context"]["snapshot"] = {"status": "available", "source_type": "pod"}
    ide = _IdeRow(svc, records, row)
    ide.unpacked = []

    async def unpack(_host, _port, path, **_options):
        ide.unpacked.append(Path(path).read_bytes())
        return 0, b""

    monkeypatch.setattr(
        "orchestrator.services.ide_session.stream_extract_snapshot", unpack
    )
    snapshots = SnapshotService()
    snapshots._available, snapshots._bucket, snapshots._s3 = True, "b", store
    svc._snapshot_service = snapshots
    svc._repair_git_after_snapshot = AsyncMock(return_value=True)
    svc._seed_ide_profile_for_user = AsyncMock()
    svc._wait_for_code_server = AsyncMock(return_value=True)
    svc._restore_gitea_container = AsyncMock(return_value=True)
    return ide


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "why",
    [
        "away",
        "breaks_off",
        "refuses",
        "refuses_once",
        "refuses_the_archive",
        "away_since_start",
        "own_disk_is_full",
    ],
)
async def test_the_ide_waits_for_a_store_that_is_away(
    service_factory,
    ide_restore_records,
    browser_ide_transport_available,
    monkeypatch,
    caplog,
    tmp_path,
    why,
):
    """From Git it would look as if the files were lost, and it would stay open for
    hours. So it says what is wrong, and the next opening brings the files."""
    svc = service_factory
    store = _BreaksOffInTheMiddle() if why == "breaks_off" else _SavedFiles()
    ide = _ide_with_saved_files(svc, ide_restore_records, monkeypatch, store)
    if why == "away":
        store.refuses = EndpointConnectionError(endpoint_url="http://store")
    elif why.startswith("refuses"):
        store.refuses = ClientError({"Error": {"Code": "503"}}, "GetObject")
        store.times = 1 if why == "refuses_once" else 99
        store.refused = "env.tar.zst" if why == "refuses_the_archive" else ""
    elif why == "own_disk_is_full":
        monkeypatch.setenv("SNAPSHOT_TMPDIR", str(tmp_path))
        monkeypatch.setattr(
            snapshot_service,
            "open",
            lambda *_: open("/dev/full", "wb", 0),
            raising=False,
        )
    elif why == "away_since_start":
        svc._snapshot_service._available = False
        svc._snapshot_service._store_settings = {"endpoint": "http://store"}

    await _ide_pass(svc, "snapshot", "pod")

    assert (await svc.get_session_status(IDE_JOB)) == {
        "status": "failed",
        "code_server_url": None,
        "error": IDE_STORE_AWAY,
    }
    svc._restore_gitea_container.assert_not_awaited()
    assert ide.unpacked == []
    # The limit of today counts the try. It holds nothing before that.
    record = ide_restore_records.of(IDE_JOB)
    assert (record["attempts"], record["held"]) == (1, False)

    if why == "own_disk_is_full":
        # The log names the disk: the file on it, and what was wrong.
        [line] = [m for m in caplog.messages if m.startswith("S3 download failed")]
        assert f"{tmp_path}/restore_" in line
        assert "No space left on device" in line
        monkeypatch.delattr(snapshot_service, "open")
    svc._snapshot_service._available = True
    svc._snapshot_service._s3 = _SavedFiles()
    assert (await svc.start_session(IDE_JOB))["status"] == "restoring"
    await svc._restore_tasks[IDE_JOB]

    assert ide.unpacked == [IDE_FILES]
    svc._restore_gitea_container.assert_not_awaited()
    svc._container_provisioner.complete_ide_restore_work.assert_awaited_once()


@pytest.mark.asyncio
@pytest.mark.parametrize("why", ["missing", "no_archive", "checksum", "no_store"])
async def test_the_ide_opens_from_git_when_the_archive_is_missing_or_broken(
    service_factory, ide_restore_records, monkeypatch, why
):
    svc = service_factory
    store = _SavedFiles(digest="0" * 64 if why == "checksum" else None)
    if why == "missing":
        store.store.clear()
    elif why == "no_archive":
        del store.store[store.prefix + "env.tar.zst"]
    ide = _ide_with_saved_files(svc, ide_restore_records, monkeypatch, store)
    if why == "no_store":
        svc._snapshot_service._available = False

    await _ide_pass(svc, "snapshot", "pod")

    svc._restore_gitea_container.assert_awaited_once()
    assert ide.unpacked == []
    assert ide_restore_records.of(IDE_JOB) is None


@pytest.mark.asyncio
async def test_a_pass_on_a_held_record_writes_nothing(
    service_factory, ide_restore_records
):
    svc = service_factory
    held = {
        "attempts": 5,
        "last_error": "IDE restore failed",
        "held": True,
        "held_at": "2026-12-03T12:00:00+00:00",
    }
    ide_restore_records.records[(IDE_JOB, "ide_restore")] = dict(held)
    ide = _IdeRow(svc, ide_restore_records, _ide_pod_job())
    svc._install_and_sync_managed_repository_over_ssh = AsyncMock(return_value=True)

    await _ide_pass(svc)

    svc._set_session_context_if_runtime.assert_not_awaited()
    svc._db.merge_ide_session_context.assert_not_awaited()
    provisioner = svc._container_provisioner
    provisioner.create_ide_pod.assert_not_awaited()
    provisioner.claim_ide_restore_work.assert_not_awaited()
    svc._install_and_sync_managed_repository_over_ssh.assert_not_awaited()
    assert ide.writes == []
    assert ide_restore_records.of(IDE_JOB) == held


@pytest.mark.asyncio
@pytest.mark.parametrize("why", ["pod-not-ready", "another-replica-holds-the-work"])
async def test_a_pass_that_did_not_claim_the_work_is_not_counted(
    service_factory, ide_restore_records, why
):
    svc = service_factory
    _IdeRow(svc, ide_restore_records, _ide_pod_job())
    if why == "pod-not-ready":
        svc._create_or_resume_k8s_ide = AsyncMock(return_value=None)
    else:
        svc._container_provisioner.claim_ide_restore_work = AsyncMock(return_value=None)
    svc._install_and_sync_managed_repository_over_ssh = AsyncMock(return_value=False)

    await _ide_pass(svc)

    svc._install_and_sync_managed_repository_over_ssh.assert_not_awaited()
    assert ide_restore_records.of(IDE_JOB) is None
    assert [call[0] for call in ide_restore_records.calls] == ["read"]


@pytest.mark.asyncio
async def test_an_exception_after_the_claim_is_counted_without_its_text(
    service_factory, ide_restore_records
):
    svc = service_factory
    ide = _IdeRow(svc, ide_restore_records, _ide_pod_job())
    svc._restore_gitea_container = AsyncMock(
        side_effect=RuntimeError("secret detail of the failure")
    )

    await _ide_pass(svc)

    record = ide_restore_records.of(IDE_JOB)
    assert (record["attempts"], record["held"], record["last_error"]) == (
        1,
        False,
        "IDE restore failed",
    )
    assert ide.writes == []
    svc._container_provisioner.release_ide_restore_work.assert_awaited_once()


@pytest.mark.asyncio
async def test_a_successful_pass_starts_the_count_again(
    service_factory, ide_restore_records
):
    svc = service_factory
    ide_restore_records.records[(IDE_JOB, "ide_restore")] = {
        "attempts": 2,
        "last_error": "IDE restore failed",
        "held": False,
        "held_at": None,
    }
    _IdeRow(svc, ide_restore_records, _ide_pod_job())
    svc._install_and_sync_managed_repository_over_ssh = AsyncMock(return_value=True)
    svc._wait_for_code_server = AsyncMock(return_value=True)

    await _ide_pass(svc)

    svc._container_provisioner.complete_ide_restore_work.assert_awaited_once()
    assert ide_restore_records.calls[-1] == ("reset", IDE_JOB, "ide_restore")
    record = ide_restore_records.of(IDE_JOB)
    assert (record["attempts"], record["held"]) == (0, False)
    # Nothing was written under the workspace's record, which carries the
    # agent's notice.
    assert ide_restore_records.of(IDE_JOB, "workspace_restore") is None


@pytest.mark.asyncio
async def test_opening_the_ide_again_retries_after_a_wake_that_cannot_restore(
    wake_service, wake_recorders, ide_restore_records, browser_ide_transport_available
):
    """An unfinished job reaches the IDE's own Pod when the wake cannot restore
    its workspace: the IDE's hold is reset from the row as read after the
    wake, and the workspace's record is the wake's alone."""
    from orchestrator.services.job_workspace_wake import WakeResult, WakeState

    svc = wake_service
    ide_held = {
        "attempts": 5,
        "last_error": "IDE restore failed",
        "held": True,
        "held_at": "2026-12-03T12:00:00+00:00",
    }
    ide_restore_records.records[(WAKE_JOB, "ide_restore")] = dict(ide_held)
    row = _waiting_job(
        ws=_ws("deleted", marker=True),
        workspace_restore=_hold(),
        snapshot=POD_SNAPSHOT,
        ide_restore=dict(ide_held),
        ide_session={
            "status": "failed",
            "error": IDE_RESTORE_GAVE_UP,
            "restore_type": "k8s_container",
            "source": "snapshot",
            "snapshot_type": "pod",
        },
    )
    _serve(svc, row)
    _admit_the_ide_pod(svc)
    wake_recorders.result = WakeResult(WakeState.UNAVAILABLE, "deleted")
    wake_recorders.resets = row

    result = await svc.start_session(WAKE_JOB)
    await asyncio.sleep(0)

    assert result["status"] == "restoring"
    assert ide_restore_records.calls == [("reset", WAKE_JOB, "ide_restore")]
    assert ide_restore_records.of(WAKE_JOB)["held"] is False
    # The wake reset the workspace's hold; the IDE's reset left it to the wake.
    assert row["context"]["workspace_restore"]["held"] is False
    svc._restore_session.assert_awaited_once()


def _git_env(tmp_path):
    """Git confined to ``tmp_path``: no user or system configuration, no
    search above ``tmp_path`` for a repository, and nothing in the background.

    A commit starts ``git maintenance run --auto --detach``, and its
    ``maintenance.lock`` comes and goes in ``.git/objects`` while a test
    deletes that folder. A file, because a push does not hand
    ``GIT_CONFIG_COUNT`` on to the repository it writes to."""
    env = {
        key: value for key, value in os.environ.items() if not key.startswith("GIT_")
    }
    home = tmp_path / "home"
    home.mkdir()
    config = tmp_path / "gitconfig"
    config.write_text("[maintenance]\n\tauto = false\n")
    env.update(
        HOME=str(home),
        GIT_CONFIG_NOSYSTEM="1",
        GIT_CONFIG_GLOBAL=str(config),
        GIT_CEILING_DIRECTORIES=str(tmp_path),
    )
    return env


def _run(env, *command):
    return subprocess.run(
        list(command), env=env, capture_output=True, text=True, timeout=60
    )


def _repository_with_one_commit(env, tmp_path):
    """``tmp_path/ws`` with one commit on ``main``, pushed to a local bare
    remote ``origin``."""
    remote = tmp_path / "remote.git"
    ws = tmp_path / "ws"
    for command in (
        ("git", "init", "-q", "--bare", "-b", "main", str(remote)),
        ("git", "init", "-q", "-b", "main", str(ws)),
    ):
        assert _run(env, *command).returncode == 0
    (ws / "a.txt").write_text("a\n")
    for command in (
        ("git", "-C", str(ws), "add", "a.txt"),
        ("git", "-C", str(ws), "-c", "user.name=t", "-c", "user.email=t@t")
        + ("commit", "-q", "-m", "one"),
        ("git", "-C", str(ws), "remote", "add", "origin", str(remote)),
        ("git", "-C", str(ws), "push", "-q", "origin", "main"),
    ):
        done = _run(env, *command)
        assert done.returncode == 0, done.stderr
    return ws


def _listing(folder):
    return sorted(str(path.relative_to(folder)) for path in folder.rglob("*"))


@pytest.mark.skipif(shutil.which("git") is None, reason="git is not installed")
def test_git_folder_without_objects_is_repaired(tmp_path):
    from orchestrator.services.ide_session import (
        git_fetch_and_repoint_fragment,
        git_objects_repair_fragment,
    )

    env = _git_env(tmp_path)
    ws = _repository_with_one_commit(env, tmp_path)
    head = _run(env, "git", "-C", str(ws), "rev-parse", "HEAD").stdout.strip()
    # A snapshot leaves .git/objects out: Git no longer sees a repository.
    shutil.rmtree(ws / ".git" / "objects")
    assert _run(env, "git", "-C", str(ws), "rev-parse", "HEAD").returncode == 128

    repaired = _run(
        env,
        "bash",
        "-c",
        "set -eu; "
        + git_objects_repair_fragment(str(ws), "main")
        + git_fetch_and_repoint_fragment(str(ws), "main"),
    )

    assert repaired.returncode == 0, repaired.stderr
    status = _run(env, "git", "-C", str(ws), "status", "--porcelain")
    assert status.returncode == 0, status.stderr
    assert status.stdout == ""
    assert _run(env, "git", "-C", str(ws), "rev-parse", "HEAD").stdout.strip() == head


_FROZEN_TAG = "abcd1234-job-frozen-phase-0"
_AUTHOR = ("-c", "user.name=t", "-c", "user.email=t@t")


def _repair_and_fetch(ws, branch="main"):
    """The Git part of the IDE's managed Git command, under its ``set -eu``."""
    from orchestrator.services.ide_session import (
        git_fetch_and_repoint_fragment,
        git_objects_repair_fragment,
    )

    return (
        "set -eu; "
        + git_objects_repair_fragment(str(ws), branch)
        + git_fetch_and_repoint_fragment(str(ws), branch)
    )


def _git_ok(env, ws, *args):
    done = _run(env, "git", "-C", str(ws), *args)
    assert done.returncode == 0, done.stderr
    return done.stdout.strip()


def _origin_tip(env, tmp_path, branch="main"):
    return _git_ok(env, tmp_path / "remote.git", "rev-parse", branch)


def _write_older_than_the_index(path, text):
    """Write a file whose mtime lies well before its index entry is written,
    as in a restored snapshot. A file written in the same second as the index
    is "racily clean", and ``git add`` would hash it again and so hide an
    index that names lost objects."""
    path.write_text(text)
    os.utime(path, (1_577_836_800, 1_577_836_800))


def _make_shape(env, ws, shape):
    """Bring ``ws`` (one commit on ``main``, pushed) into ``shape``."""
    if shape in ("pushed_tag_loose", "pushed_tag_packed", "local_tag"):
        _git_ok(env, ws, *_AUTHOR, "tag", "-a", "-m", "frozen", _FROZEN_TAG)
        if shape != "local_tag":
            _git_ok(env, ws, "push", "-q", "origin", f"refs/tags/{_FROZEN_TAG}")
        if shape == "pushed_tag_packed":
            _git_ok(env, ws, "pack-refs", "--all")
    elif shape in ("unpushed_commit", "detached_at_unpushed_commit"):
        _write_older_than_the_index(ws / "b.txt", "b\n")
        _git_ok(env, ws, "add", "b.txt")
        _git_ok(env, ws, *_AUTHOR, "commit", "-q", "-m", "two")
        if shape == "detached_at_unpushed_commit":
            _git_ok(env, ws, "checkout", "-q", "--detach")
    elif shape == "staged_file":
        _write_older_than_the_index(ws / "c.txt", "c\n")
        _git_ok(env, ws, "add", "c.txt")
    elif shape == "detached_at_pushed_tag":
        # A checkout of the agent's frozen-phase tag after the branch moved on.
        _git_ok(env, ws, *_AUTHOR, "tag", "-a", "-m", "frozen", _FROZEN_TAG)
        (ws / "a.txt").write_text("a2\n")
        _git_ok(env, ws, *_AUTHOR, "commit", "-q", "-a", "-m", "two")
        _git_ok(env, ws, "push", "-q", "origin", "main", f"refs/tags/{_FROZEN_TAG}")
        _git_ok(env, ws, "checkout", "-q", "--detach", _FROZEN_TAG)
    else:
        raise AssertionError(shape)


#: The file each shape leaves to rescue: (name, content).
_RESCUED_FILE = {
    "unpushed_commit": ("b.txt", "b\n"),
    "staged_file": ("c.txt", "c\n"),
    "detached_at_unpushed_commit": ("b.txt", "b\n"),
}


@pytest.mark.skipif(shutil.which("git") is None, reason="git is not installed")
@pytest.mark.parametrize(
    "shape",
    [
        "pushed_tag_loose",
        "pushed_tag_packed",
        "local_tag",
        "unpushed_commit",
        "staged_file",
        "detached_at_unpushed_commit",
        "detached_at_pushed_tag",
    ],
)
def test_git_folder_without_objects_and_outside_refs_is_repaired(tmp_path, shape):
    """A job-end snapshot keeps every ref, the index and HEAD but leaves
    ``.git/objects`` out. ``fetch origin main`` brings only the branch's
    objects, so a ref outside it (the agent's frozen-phase tag, a local tag,
    an unpushed commit, a detached HEAD) would still name a missing object
    and fail the fetch's connectivity check, and an index that names lost
    objects would refuse every commit."""
    env = _git_env(tmp_path)
    ws = _repository_with_one_commit(env, tmp_path)
    _make_shape(env, ws, shape)
    shutil.rmtree(ws / ".git" / "objects")

    repaired = _run(env, "bash", "-c", _repair_and_fetch(ws))

    assert repaired.returncode == 0, repaired.stderr
    every_object = _run(
        env, "git", "-C", str(ws), "rev-list", "--all", "--objects", "--quiet"
    )
    assert every_object.returncode == 0, every_object.stderr
    # After a repair the IDE's copy is on the job's branch at the fetched tip.
    assert _git_ok(env, ws, "symbolic-ref", "HEAD") == "refs/heads/main"
    assert _git_ok(env, ws, "rev-parse", "HEAD") == _origin_tip(env, tmp_path)
    status = _run(env, "git", "-C", str(ws), "status", "--porcelain")
    assert status.returncode == 0, status.stderr
    if shape in _RESCUED_FILE:
        # The unpushed commit or the staged state itself was already lost
        # with the object store; the file is still in the working tree, and
        # it can be committed again.
        name, content = _RESCUED_FILE[shape]
        assert (ws / name).read_text() == content
        _git_ok(env, ws, "add", "-A")
        committed = _run(
            env, "git", "-C", str(ws), *_AUTHOR, "commit", "-q", "-m", "rescue"
        )
        assert committed.returncode == 0, committed.stderr
        collected = _run(env, "git", "-C", str(ws), "gc", "--quiet")
        assert collected.returncode == 0, collected.stderr
        # Before the commit the file showed as untracked, not as staged.
        assert status.stdout == f"?? {name}\n"
    elif shape == "detached_at_pushed_tag":
        # The tag's files differ from the branch's tip: a change, not a loss.
        assert (ws / "a.txt").read_text() == "a\n"
        assert status.stdout == " M a.txt\n"
    else:
        assert status.stdout == ""


@pytest.mark.skipif(shutil.which("git") is None, reason="git is not installed")
def test_a_repair_whose_fetch_failed_is_finished_by_the_next_pass(tmp_path):
    """Pins the ruling that the repoint is not gated on the repair: a pass
    whose fetch failed after the repair leaves ``objects/`` in place, so the
    next pass skips the repair, and its "HEAD does not resolve" repoint must
    still finish the work."""
    from orchestrator.services.ide_session import git_objects_repair_fragment

    env = _git_env(tmp_path)
    ws = _repository_with_one_commit(env, tmp_path)
    _make_shape(env, ws, "local_tag")
    _make_shape(env, ws, "unpushed_commit")
    shutil.rmtree(ws / ".git" / "objects")
    # The first pass: the repair ran, its fetch failed.
    first = _run(
        env, "bash", "-c", "set -eu; " + git_objects_repair_fragment(str(ws), "main")
    )
    assert first.returncode == 0, first.stderr

    following = _run(env, "bash", "-c", _repair_and_fetch(ws))

    assert following.returncode == 0, following.stderr
    assert _git_ok(env, ws, "rev-parse", "HEAD") == _origin_tip(env, tmp_path)
    _git_ok(env, ws, "add", "-A")
    committed = _run(
        env, "git", "-C", str(ws), *_AUTHOR, "commit", "-q", "-m", "rescue"
    )
    assert committed.returncode == 0, committed.stderr


@pytest.mark.skipif(shutil.which("git") is None, reason="git is not installed")
def test_an_unborn_head_in_a_whole_repository_is_pointed_at_the_fetched_tip(
    tmp_path,
):
    """Pins the accepted cost of the same ruling: a whole repository whose
    HEAD is unborn (an orphan branch) gets that branch at the fetched tip and
    its index rebuilt; its files are untouched, a staged file becomes
    untracked."""
    env = _git_env(tmp_path)
    ws = _repository_with_one_commit(env, tmp_path)
    _git_ok(env, ws, "checkout", "-q", "--orphan", "newb")
    (ws / "z.txt").write_text("z\n")
    _git_ok(env, ws, "add", "z.txt")

    done = _run(env, "bash", "-c", _repair_and_fetch(ws))

    assert done.returncode == 0, done.stderr
    assert (ws / "z.txt").read_text() == "z\n"
    assert _git_ok(env, ws, "rev-parse", "HEAD") == _origin_tip(env, tmp_path)
    assert _git_ok(env, ws, "symbolic-ref", "HEAD") == "refs/heads/newb"
    assert _git_ok(env, ws, "status", "--porcelain") == "?? z.txt"


@pytest.mark.skipif(shutil.which("git") is None, reason="git is not installed")
def test_the_step_after_the_fetch_can_be_run_again(tmp_path):
    """Git writes the index before it moves the ref: a pass cut between the
    two leaves the fetched tip's index and no branch ref, and the next pass
    finishes the work."""
    env = _git_env(tmp_path)
    ws = _repository_with_one_commit(env, tmp_path)
    shutil.rmtree(ws / ".git" / "objects")
    first = _run(env, "bash", "-c", _repair_and_fetch(ws))
    assert first.returncode == 0, first.stderr
    # The cut: the index is written, the branch ref is not.
    _git_ok(env, ws, "update-ref", "-d", "refs/heads/main")

    following = _run(env, "bash", "-c", _repair_and_fetch(ws))

    assert following.returncode == 0, following.stderr
    assert _git_ok(env, ws, "symbolic-ref", "HEAD") == "refs/heads/main"
    assert _git_ok(env, ws, "rev-parse", "HEAD") == _origin_tip(env, tmp_path)
    status = _run(env, "git", "-C", str(ws), "status", "--porcelain")
    assert status.returncode == 0, status.stderr
    # ``git status`` passes over an index that names lost objects;
    # ``git write-tree`` does not.
    tree = _run(env, "git", "-C", str(ws), "write-tree")
    assert tree.returncode == 0, tree.stderr


@pytest.mark.skipif(shutil.which("git") is None, reason="git is not installed")
def test_the_repair_drops_an_index_with_undo_records(tmp_path):
    """A merge that stopped on a conflict leaves an index that names both
    sides' versions of the file; after the object store is lost they are
    gone, and an index still naming them would fail ``git gc``."""
    env = _git_env(tmp_path)
    ws = _repository_with_one_commit(env, tmp_path)
    _git_ok(env, ws, "checkout", "-q", "-b", "side")
    (ws / "a.txt").write_text("side\n")
    _git_ok(env, ws, *_AUTHOR, "commit", "-q", "-a", "-m", "side")
    _git_ok(env, ws, "checkout", "-q", "main")
    (ws / "a.txt").write_text("main\n")
    _git_ok(env, ws, *_AUTHOR, "commit", "-q", "-a", "-m", "main")
    merged = _run(env, "git", "-C", str(ws), *_AUTHOR, "merge", "-q", "side")
    assert merged.returncode != 0, "the merge was expected to conflict"
    shutil.rmtree(ws / ".git" / "objects")

    done = _run(env, "bash", "-c", _repair_and_fetch(ws))

    assert done.returncode == 0, done.stderr
    collected = _run(env, "git", "-C", str(ws), "gc", "--quiet")
    assert collected.returncode == 0, collected.stderr


@pytest.mark.skipif(shutil.which("git") is None, reason="git is not installed")
def test_a_leftover_index_lock_or_head_lock_does_not_fail_the_pass(tmp_path):
    env = _git_env(tmp_path)
    ws = _repository_with_one_commit(env, tmp_path)
    shutil.rmtree(ws / ".git" / "objects")
    (ws / ".git" / "index.lock").write_text("")
    (ws / ".git" / "HEAD.lock").write_text("")

    done = _run(env, "bash", "-c", _repair_and_fetch(ws))

    assert done.returncode == 0, done.stderr
    assert _git_ok(env, ws, "rev-parse", "HEAD") == _origin_tip(env, tmp_path)


@pytest.mark.skipif(shutil.which("git") is None, reason="git is not installed")
def test_a_failed_fetch_ends_with_its_own_status(tmp_path):
    """Status 42 tells a fetch that failed apart from the other steps of the
    managed Git command."""
    from orchestrator.services.ide_session import IDE_GIT_FETCH_FAILED_STATUS

    env = _git_env(tmp_path)
    ws = _repository_with_one_commit(env, tmp_path)
    shutil.rmtree(tmp_path / "remote.git")

    done = _run(env, "bash", "-c", _repair_and_fetch(ws))

    assert IDE_GIT_FETCH_FAILED_STATUS == 42
    assert done.returncode == 42, done.stderr


@pytest.mark.skipif(shutil.which("git") is None, reason="git is not installed")
def test_the_repair_puts_head_on_a_job_branch_whose_name_has_a_slash(tmp_path):
    branch = "job/abcd1234"
    env = _git_env(tmp_path)
    ws = _repository_with_one_commit(env, tmp_path)
    _git_ok(env, ws, "push", "-q", "origin", f"main:refs/heads/{branch}")
    shutil.rmtree(ws / ".git" / "objects")

    done = _run(env, "bash", "-c", _repair_and_fetch(ws, branch))

    assert done.returncode == 0, done.stderr
    assert _git_ok(env, ws, "symbolic-ref", "HEAD") == f"refs/heads/{branch}"
    assert _git_ok(env, ws, "rev-parse", "HEAD") == _origin_tip(env, tmp_path, branch)
    assert _git_ok(env, ws, "status", "--porcelain") == ""


@pytest.mark.skipif(shutil.which("git") is None, reason="git is not installed")
def test_a_repository_with_its_objects_keeps_its_refs(tmp_path):
    from orchestrator.services.ide_session import (
        git_fetch_and_repoint_fragment,
        git_objects_repair_fragment,
    )

    env = _git_env(tmp_path)
    ws = _repository_with_one_commit(env, tmp_path)
    git = ("git", "-C", str(ws))
    tagged = _run(env, *git, *_AUTHOR, "tag", "-a", "-m", "frozen", _FROZEN_TAG)
    assert tagged.returncode == 0, tagged.stderr
    tag_ref = f"refs/tags/{_FROZEN_TAG}"
    before = _run(env, *git, "rev-parse", tag_ref).stdout.strip()

    done = _run(
        env,
        "bash",
        "-c",
        "set -eu; "
        + git_objects_repair_fragment(str(ws), "main")
        + git_fetch_and_repoint_fragment(str(ws), "main"),
    )

    assert done.returncode == 0, done.stderr
    after = _run(env, *git, "rev-parse", "--verify", tag_ref)
    assert after.returncode == 0, after.stderr
    assert after.stdout.strip() == before


@pytest.mark.skipif(shutil.which("git") is None, reason="git is not installed")
def test_repair_fragment_leaves_a_whole_repository_alone(tmp_path):
    from orchestrator.services.ide_session import git_objects_repair_fragment

    env = _git_env(tmp_path)
    ws = _repository_with_one_commit(env, tmp_path)
    plain = tmp_path / "plain"
    plain.mkdir()
    (plain / "notes.txt").write_text("no repository here\n")
    before = {folder: _listing(folder) for folder in (ws, plain)}

    for folder in (ws, plain):
        done = _run(env, "bash", "-c", git_objects_repair_fragment(str(folder), "main"))
        assert done.returncode == 0, done.stderr

    assert {folder: _listing(folder) for folder in (ws, plain)} == before


def _managed_repository_payload():
    return {
        "version": 1,
        "authority_id": "2fd83ae5-f72c-41db-ae18-02e69d598aef",
        "generation": 1,
        "access_mode": "write",
        "repo_name": "demo",
        "repository_owner": "srw",
        "alias": "srw-repo-2fd83ae5f72c41dbae1802e69d598aef",
        "ssh_host": "srw-gitea",
        "ssh_port": 2222,
        "clone_url": ("ssh://srw-repo-2fd83ae5f72c41dbae1802e69d598aef/srw/demo.git"),
        "public_key_fingerprint": f"SHA256:{'A' * 43}",
        "private_key": "private-material",
    }


@pytest.mark.parametrize("require_existing", [True, False])
def test_managed_git_command_contains_the_repair_before_its_git_branch(
    require_existing,
):
    from orchestrator.services.ide_session import (
        IdeSessionService,
        git_fetch_and_repoint_fragment,
        git_objects_repair_fragment,
    )

    workspace = "/home/agent-host/workspace"
    command, _secret = IdeSessionService._managed_git_command(
        _managed_repository_payload(),
        branch="main",
        workspace_path=workspace,
        require_existing=require_existing,
    )

    fragment = git_objects_repair_fragment(workspace, "main")
    assert fragment == (
        "if test -d /home/agent-host/workspace/.git && "
        "! test -d /home/agent-host/workspace/.git/objects; "
        "then mkdir -p /home/agent-host/workspace/.git/objects; "
        "rm -rf /home/agent-host/workspace/.git/refs "
        "/home/agent-host/workspace/.git/packed-refs "
        "/home/agent-host/workspace/.git/logs; "
        "rm -f /home/agent-host/workspace/.git/index "
        "/home/agent-host/workspace/.git/index.lock "
        "/home/agent-host/workspace/.git/HEAD.lock; "
        "mkdir -p /home/agent-host/workspace/.git/refs/heads "
        "/home/agent-host/workspace/.git/refs/tags; "
        "git -C /home/agent-host/workspace symbolic-ref HEAD refs/heads/main; fi; "
    )
    fetch = git_fetch_and_repoint_fragment(workspace, "main")
    assert fetch == (
        "git -C /home/agent-host/workspace fetch origin main || exit 42; "
        "git -C /home/agent-host/workspace rev-parse -q --verify HEAD >/dev/null "
        "|| git -C /home/agent-host/workspace reset -q FETCH_HEAD; "
    )
    assert command.count(fragment) == 1
    assert command.count(fetch) == 1
    assert command.index(fragment) < command.index("remote set-url origin")
    assert command.index(fragment) < command.index(f"if test -d {workspace}/.git; then")
    assert (
        command.index("remote set-url origin")
        < command.index(fetch)
        < command.index("else test -z")
        < command.index("git clone --branch main")
    )
