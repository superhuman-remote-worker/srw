"""A sleeping Job or Session whose kept disk is missing: its wake makes no empty one.

On real PostgreSQL, with the real wake, Resume and ``create_vm``. The answer of the VM
controller about the disk is faked.
"""
# ruff: noqa: F811 -- imported pytest fixtures and their parameter names

from __future__ import annotations

import json
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from fastapi import HTTPException

from orchestrator.services import job_controls, manifest_execution_snapshot
from orchestrator.services.vm_provisioner import VMProvisioner
from tests.test_job_end_saves_first_real_postgres import _unchecked
from tests.test_job_vm_never_made_real_postgres import Job
from tests.test_missing_vm_disk_real_postgres import (
    GOES_ON,
    MISSING,
    REPLACED,
    Store,
    _rows,
)
from tests.test_vm_idle_wake_limit_real_postgres import (
    _base_db,  # noqa: F401
    _db_fixture,  # noqa: F401
    _schema_applied,  # noqa: F401
    db,  # noqa: F401
    pg_dsn,  # noqa: F401
    postgres_db_fixture,  # noqa: F401
    releasing_session,
    runtime_schema,  # noqa: F401
    session_db,  # noqa: F401
    session_schema,  # noqa: F401
    waking_job,
    whole_schema,  # noqa: F401
)


def _left(monkeypatch, provisioner, **said):
    """The controller's signed answer about somebody who sleeps. The VM is gone."""
    monkeypatch.setattr(VMProvisioner, "answers_are_signed", True)
    left = {
        "machine": False,
        "stranger": None,
        "pvc_uid": None,
        "made_by": None,
        "maker_known": True,
        "going": False,
        "takes_disk": False,
        "namespace": "workers",
    }
    ask = AsyncMock(return_value=left | said)
    provisioner.what_is_left_of_job_vm = ask
    return ask


@pytest.mark.asyncio
@pytest.mark.parametrize("other", [None, str(uuid4())], ids=["missing", "replaced"])
async def test_a_wake_makes_no_empty_disk(db, monkeypatch, other):
    job = await waking_job(db, monkeypatch)
    created = await db.fetchval("SELECT count(*) FROM vm_creation_retries")
    _left(monkeypatch, job.service.provisioner, pvc_uid=other)

    for _ in range(3):
        await job.tick()

    said = await job.public()
    # It looks again by itself: the disk can come back.
    assert said.pop("next_retry_at")
    assert said == (REPLACED if other else MISSING)
    assert (await job.operation())["phase"] == "wake_held"
    assert await db.fetchval("SELECT count(*) FROM vm_creation_retries") == created


@pytest.mark.asyncio
async def test_a_wake_that_cannot_tell_asks_again(db, monkeypatch):
    job = await waking_job(db, monkeypatch)
    ask = _left(monkeypatch, job.service.provisioner, namespace=None)
    await job.tick()
    waits = await job.operation()
    assert (waits["phase"], waits["reason"]) == ("waking", "volume_unchecked")

    ask.return_value = ask.return_value | {"pvc_uid": job.identity["pvc_uid"]}
    await job.tick()

    assert (await job.operation())["wake_request_id"] is not None


@pytest.mark.asyncio
async def test_a_person_ends_a_sleep_whose_disk_is_missing(db, monkeypatch, tmp_path):
    job = await waking_job(db, monkeypatch)
    provisioner, disk = job.service.provisioner, job.identity["pvc_uid"]
    image = json.loads(
        await db.fetchval("SELECT canonical_request FROM vm_creation_retries LIMIT 1")
    )["vm_image"]
    store = Store(db, monkeypatch, tmp_path)
    await store.save(job, b"files")
    ask = _left(monkeypatch, provisioner)
    await job.tick()
    assert (await job.operation())["phase"] == "wake_held"
    controls = Job.resume_controls(
        SimpleNamespace(db=db, commands=False, provisioner=provisioner), tmp_path
    )
    # The rendered configuration of the Job is not what this is about.
    monkeypatch.setattr(
        manifest_execution_snapshot, "srw_snapshot_config", lambda _: ({}, {})
    )

    async def click(person):
        return await controls.resume_job_internal(
            job.owner,
            user={"id": str(uuid4())} if person else None,
            job=await db.get_job(job.owner),
        )

    with pytest.raises(HTTPException) as refused:
        await click(person=False)
    assert refused.value.detail == job_controls._ONLY_A_PERSON_MESSAGE
    # The controller does not answer: the sleep stays as it is.
    left, ask.return_value = ask.return_value, None
    with pytest.raises(HTTPException) as refused:
        await click(person=True)
    assert refused.value.status_code == 503
    assert (await job.operation())["phase"] == "wake_held"
    ask.return_value = left

    answer = await click(person=True)

    assert answer["status"] == "queued"
    assert answer["message"] == GOES_ON + job_controls._OLDER_COPY_MESSAGE
    for _ in range(5):
        await store.save(job, b"new files")
    assert store.kept(job, disk) == b"files"
    slept = await job.operation()
    assert (slept["phase"], slept["reason"]) == ("superseded", "volume_missing")
    assert slept["closed_at"] is not None
    rows = await _rows(SimpleNamespace(db=db, owner=job.owner))
    assert ("job_kept_disk_missing", "missing", disk) in rows
    assert await provisioner.create_vm(job.owner, vm_image=image)
    vm = (await job.context())["vm"]
    assert vm["creation_preflight"]["expected_pvc_uid"] is None


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("said", "phase", "reason"),
    [
        ({}, "wake_held", "volume_missing"),
        ({"pvc_uid": str(uuid4())}, "wake_held", "volume_replaced"),
        ({"namespace": None}, "waking", "volume_unchecked"),
    ],
)
async def test_a_wake_of_a_session_makes_no_empty_disk(
    session_db,
    monkeypatch,
    said,
    phase,
    reason,
):
    session = await (await releasing_session(session_db, monkeypatch)).fall_asleep()
    monkeypatch.setenv("VM_MODE", "same-cluster")
    provisioner = VMProvisioner()
    provisioner.connect(session_db)
    ask = _left(monkeypatch, provisioner, **said)
    await _unchecked(
        session_db,
        "UPDATE threads SET metadata=jsonb_set(metadata,'{vm,namespace}',"
        "'\"workers\"') WHERE id=$1",
        session.owner,
    )
    before = await session.vm()

    async def restore(owner, *, wake_operation_id):
        thread = await session_db.get_thread(owner)
        return await provisioner.create_thread_vm(
            owner,
            wake_operation_id=wake_operation_id,
            expected_runtime_generation=str(thread["runtime_generation"]),
            expected_vm_context=await session.vm(),
        )

    session.service.thread_workspace_suspension.restore_thread_workspace = restore
    assert await session.service.store.request_thread_wake(
        str(session.owner), execution_requested=True
    )

    for _ in range(3):
        await session.tick()

    row = await session.operation()
    assert (row["phase"], row["reason"]) == (phase, reason)
    page = await session.public()
    # That it could not be checked is said only when it lasts.
    said_now = None if phase == "waking" else reason
    assert (page["state"], page.get("reason_code")) == (phase, said_now)
    vm = await session.vm()
    assert vm.pop("kept_disk_not_there")["reason"] == reason
    assert vm == before and ask.await_count >= 1
    assert not await session_db.fetchval("SELECT count(*) FROM vm_creation_retries")
