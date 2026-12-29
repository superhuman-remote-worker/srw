"""The end of a Job must release its VM, whatever status the VM has.

An allowlist of statuses once let every other one fall through, so the VM's
rootdisk DataVolume (20 GiB) and its Headscale node leaked for good.
``suspended`` is the case that matters: the rootdisk is kept on purpose then.
See knowledge-base/knowledge/issues/vm_reliability_assessment.md P1-7.

A Session's VM is not released here: see ``test_pinned_retirement_operations``
and ``test_session_vm_disk_goes_only_by_delete_real_postgres``.
"""

from __future__ import annotations

from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import pytest

import orchestrator.main as orch_main
from orchestrator.services import container_provisioner as container_provisioner_module
from orchestrator.services import vm_provisioner as vm_provisioner_module
from orchestrator.services import (
    vm_workspace_recovery_store as vm_workspace_recovery_store_module,
)
from tests import _b09_control_seams as control_seams


@pytest.fixture(autouse=True)
def legacy_resource_cleanup(monkeypatch):
    """These synthetic teardown owners have no v3 creation/retry charge."""
    import orchestrator.services.vm_workspace_recovery_store as recovery

    monkeypatch.setattr(
        recovery, "prepare_vm_cleanup_resource", AsyncMock(return_value=None)
    )


def _allow_cleanup_store():
    return SimpleNamespace(
        acquire_cleanup_permit=AsyncMock(
            return_value=SimpleNamespace(allowed=True, admission_id=None)
        ),
        open_job_terminal_keep=AsyncMock(return_value=False),
        open_job_terminal_purge=AsyncMock(return_value=None),
        withdraw_unsent_job_terminal_purge=AsyncMock(return_value=False),
    )


async def _cleanup_job(status):
    """Run the real cleanup for a job whose VM sits at ``status``."""
    identity = SimpleNamespace(
        provision_generation="8d6f28f4-cc40-4adc-9ad3-343831f7874d",
        rootdisk_pvc_uid="8d6f28f4-cc40-4adc-9ad3-343831f7874e",
    )
    context = (
        {
            "vm": {
                "status": status,
                "ssh_host": "vm-job",
                "ssh_port": 30022,
                "provision_generation": identity.provision_generation,
            }
        }
        if status is not None
        else {}
    )
    conn = SimpleNamespace(fetchval=AsyncMock(return_value=False))

    @asynccontextmanager
    async def acquire():
        yield conn

    vm_provisioner = SimpleNamespace(
        is_available=True,
        lifecycle_available=True,
        capture_vm_teardown_identity=AsyncMock(return_value=identity),
        release_vm_captured=AsyncMock(
            return_value=SimpleNamespace(disposition="completed")
        ),
    )
    with (
        patch.object(
            orch_main.app.state.resources,
            "postgres_db",
            SimpleNamespace(
                get_job=AsyncMock(return_value={"id": "j1", "context": context}),
                acquire=acquire,
            ),
        ),
        patch.object(vm_provisioner_module, "vm_provisioner", vm_provisioner),
        patch.object(
            container_provisioner_module,
            "container_provisioner",
            SimpleNamespace(is_available=False),
        ),
        patch.object(
            vm_workspace_recovery_store_module,
            "VMWorkspaceRecoveryStore",
            return_value=_allow_cleanup_store(),
        ),
    ):
        await control_seams.archive_and_cleanup_workspace("j1")
    return vm_provisioner, identity


class TestJobVmReleasedOnTeardown:
    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "status",
        ["suspended", "ready", "created", "provisioning", "failed", "delete_failed"],
    )
    async def test_a_vm_that_may_still_be_there_is_released(self, status):
        provisioner, _ = await _cleanup_job(status)
        assert provisioner.release_vm_captured.await_count == 1

    @pytest.mark.asyncio
    @pytest.mark.parametrize("status", ["deleted", "deleting", None])
    async def test_a_vm_that_is_gone_or_never_was_is_left_alone(self, status):
        provisioner, _ = await _cleanup_job(status)
        provisioner.release_vm_captured.assert_not_awaited()
