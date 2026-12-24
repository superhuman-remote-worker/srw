"""A recycled VM's disk is named in its record, and stays one that was not used.

The dispatcher gives a VM back that did not boot, and its Job gets a new one on
the same disk. The installation is the one of the test beside this one.
"""
# ruff: noqa: F811 -- imported pytest fixtures and their parameter names

from __future__ import annotations

import time
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest

from orchestrator.services.lifecycle.vm_manager import VMInstanceManager
from orchestrator.services.vm_provisioner import VMTeardownResult
from orchestrator.services.vm_provisioning_cleanup import recycle_provisioning_vm
from orchestrator.services.vm_workspace_recovery_store import (
    VMWorkspaceRecoveryStore,
)
from tests.test_used_vm_disk_not_replaced_real_postgres import (
    Hosting,
    _resume_after_a_failed_start,
    _write,
)
from tests.test_vm_lifecycle_cleanup_real_postgres import (
    _schema,
    _schema_applied,  # noqa: F401
    db as _db_fixture,
    pg_dsn,  # noqa: F401
    postgres_db_fixture,  # noqa: F401
    profiled_idle_image_policy,  # noqa: F401
)

db = _db_fixture


@pytest.mark.asyncio
@pytest.mark.parametrize("ended", [False, True])
@pytest.mark.parametrize("known", [True, False])
async def test_a_failed_import_is_made_anew_after_a_recycle(
    db, monkeypatch, known, ended
):
    """The recycle of a first VM that never ran keeps a disk that nobody used.

    Also when the Job ended during it, and the minute pass finished it."""
    await _schema(db)
    owner = uuid4()
    await db.execute(
        "INSERT INTO jobs(id,description,status,execution_lane,context,"
        "config_override) VALUES($1,'a VM','created','pinned','{}',"
        '\'{"workspace":{"backend":"vm"}}\')',
        owner,
    )
    hosting = Hosting(db, monkeypatch, "job", owner)
    assert await hosting.start()
    first = hosting.disk_uid
    vm = await hosting.record()
    assert vm["rootdisk_pvc_uid"] == first
    if not known:
        # The answer to the creation was lost.
        for key in ("vm_uid", "rootdisk_pvc_uid", "identity_authenticated"):
            vm.pop(key, None)
        await _write(db, "job", owner, vm=vm)
    hosting.cluster.import_failed(hosting.owner)

    async def recycle():
        return await recycle_provisioning_vm(
            hosting.owner,
            await hosting.record(),
            db=db,
            provisioner=hosting.provisioner,
            recovery_store=VMWorkspaceRecoveryStore(db),
            now=time.time(),
        )

    if ended:
        with monkeypatch.context() as patch:
            patch.setattr(
                hosting.provisioner,
                "release_vm_captured",
                AsyncMock(return_value=VMTeardownResult("retry_pending", False)),
            )
            assert await recycle() == "retry_pending"
        await db.execute("UPDATE jobs SET status='failed' WHERE id=$1", owner)
        manager = VMInstanceManager(hosting.provisioner, None, None, db)
        assert await manager.settle_open_deletes() == 1
        await db.execute("UPDATE jobs SET status='created' WHERE id=$1", owner)
    else:
        assert await recycle() == "completed"
    vm = await hosting.record()
    assert (vm["rootdisk"], vm["rootdisk_pvc_uid"]) == ("kept", first)
    await _resume_after_a_failed_start(hosting)

    assert await hosting.start()

    assert hosting.disk_uid not in {None, first}
