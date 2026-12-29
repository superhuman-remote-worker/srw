"""The reaper keeps the disk of a Session of the present VM protocol too.

The other Sessions: ``test_session_vm_disk_goes_only_by_delete_real_postgres``.
"""
# ruff: noqa: F811 -- imported pytest fixtures and their parameter names

from __future__ import annotations

import pytest

from orchestrator.services.vm_provisioning_phases import VMProvisioningPhaseStore
from tests.test_vm_lifecycle_cleanup_real_postgres import (
    ControllerFake,
    _admissions,
    _build,
    _thread_vm,
    controller_settings,  # noqa: F401
)
from tests.test_vm_nonquota_readiness_real_postgres import _release_binding
from tests.test_vm_nonquota_retained_resume_real_postgres import (
    _base_db,  # noqa: F401
    _schema_applied,  # noqa: F401
    _thread_schema,  # noqa: F401
    adopted_source,
    db,  # noqa: F401
    pg_dsn,  # noqa: F401
    setup,  # noqa: F401
    thread_schema,  # noqa: F401
)
from tests.test_vm_resource_thread_source_real_postgres import _ready_charged_thread


@pytest.mark.asyncio
@pytest.mark.parametrize("quotas", [False, True], ids=["without_quotas", "quotas"])
async def test_the_background_keeps_the_disk_of_a_protocol_session(
    db, setup, monkeypatch, quotas
):
    if quotas:
        case = await _ready_charged_thread(db, monkeypatch)
        thread = case["thread_id"]
        assert await VMProvisioningPhaseStore(db).publish_thread_ready(
            str(thread),
            str(case["generation"]),
            case["registration"],
            case["vm_uid"],
            case["updates"],
        )
    else:
        current, _source = await adopted_source(db, setup, monkeypatch)
        assert await _release_binding(db, current) == "released"
        thread = current["id"]
    # What an agent's own report of its end writes, while the VM still runs.
    await db.execute(
        "UPDATE threads SET status='ended',ended_at=now(),total_turns=3,"
        "control_admission_agent_id=NULL WHERE id=$1",
        thread,
    )
    await db.merge_thread_vm_context(
        str(thread), {"ssh_host": "10.42.0.42", "ssh_port": 22}
    )
    vm = await _thread_vm(db, thread)
    controller = ControllerFake(
        {
            "generation": vm["provision_generation"],
            "vm_uid": vm["vm_uid"],
            "pvc_uid": vm["rootdisk_pvc_uid"],
        }
    )
    _manager, reconciler, saves = _build(db, controller)

    for _ in range(3):
        await reconciler.tick()

    assert saves == [True]
    assert not controller.vm_present and controller.disk_present
    vm = await _thread_vm(db, thread)
    assert (vm["status"], vm["rootdisk"]) == ("deleted", "kept")
    assert await _admissions(db, thread) == [("lifecycle_vm_delete", "completed")]
