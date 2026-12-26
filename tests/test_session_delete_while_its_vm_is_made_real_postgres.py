"""A Session is deleted while the durable creation of its VM is open.

With ``creationRetryEnabled`` a VM that cannot be made now is made later, and the
Session waits for it. Begin keeps the record of such a VM with the creation and not
as the Session's VM. A Delete begins there like everywhere else. A creation that
resumes the Session starts on the disk that it has kept, and the Delete takes that.

Real: PostgreSQL, the creation's own records, and the End flow that the route calls.
Faked: the agent's Pod and what the VM controller answers.
"""
# ruff: noqa: F811 -- imported pytest fixtures and their parameter names

from __future__ import annotations

import logging
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import UUID, uuid4

import pytest
from fastapi import HTTPException

from orchestrator import main
from orchestrator.application import controls
from orchestrator.services import account_retirement, session_vm_disk_delete
from orchestrator.services import vm_provisioner as vm_module
from orchestrator.services.pinned_retirement import PinnedRetirementOperations
from orchestrator.services.session_provisioner import ensure_session_workspace
from orchestrator.services.vm_creation_retry_store import VMCreationRetryStore
from tests.test_pinned_vm_failed_initial_end_real_postgres import (
    _current_zero_arguments,
    _failed_source,
    cleanup_lineage_schema,  # noqa: F401
)
from tests.test_pinned_vm_initial_binding_real_postgres import (
    _bind_protected_agent,
    _initial_vm,
    _poll,
)
from tests.test_vm_idle_wake_limit_real_postgres import creation_fails
from tests.test_vm_session_retained_resume_real_postgres import (
    _base_db,  # noqa: F401
    _schema_applied,  # noqa: F401
    db,  # noqa: F401
    pg_dsn,  # noqa: F401
    retained_resume,
    thread_schema,  # noqa: F401
)

ENDING = {
    "status": "ending",
    "retirement_disposition": "ended",
    "retirement_permanent": True,
}
NO_VM = {
    "machine": False,
    "stranger": None,
    "pvc_uid": None,
    "made_by": None,
    "made_at": None,
    "maker_known": True,
    "going": False,
    "takes_disk": False,
}


@pytest.fixture(autouse=True)
def nothing_said(monkeypatch):
    monkeypatch.setattr(session_vm_disk_delete, "_said", {})


def _installation(db, monkeypatch, provisioner, **left):
    provisioner.mode, provisioner.lifecycle_available = "same-cluster", True
    provisioner.what_is_left_of_job_vm = AsyncMock(return_value={**NO_VM, **left})
    resources = main.app.state.resources
    monkeypatch.setattr(resources, "postgres_db", db)
    monkeypatch.setattr(
        resources.session_router, "teardown_route", AsyncMock(return_value=True)
    )
    monkeypatch.setattr(vm_module, "vm_provisioner", provisioner)


async def _deletes(db, thread_id, who="person"):
    """The body of Delete as the route calls it, or a pass over a retired account."""
    flow = (
        controls.stale_agent_detector_dependencies(main.app.state.resources)
        .thread_retirement_operations()
        .end_thread_flow
    )
    if who == "person":
        thread = dict(await db.get_thread(thread_id))
        return await flow(thread_id, thread, permanent=True, force=True)
    answers = []

    async def noted(deleted, *args, **kwargs):
        answer = await flow(deleted, *args, **kwargs)
        if deleted == thread_id:
            answers.append(answer)

    owner = await db.fetchval(
        "SELECT user_id::text FROM threads WHERE id=$1", UUID(thread_id)
    )
    dependencies = SimpleNamespace(
        store=db, end_thread_flow=noted, log=logging.getLogger(__name__)
    )
    try:
        await account_retirement._delete_sessions({"user_id": owner}, dependencies)
    except account_retirement.StepPending:
        pass
    (answer,) = answers or [None]
    return answer


async def _has_begun(db, thread_id, request_id):
    thread = await db.get_thread(thread_id)
    assert thread["runtime_retirement_permanent"] is True
    assert thread["runtime_retirement_authorized_at"] is not None
    # No VM is made for it any more.
    assert await db.fetchval(
        "SELECT state FROM vm_creation_retries WHERE request_id=$1", request_id
    ) in ("cancel_requested", "settled")
    return thread


@pytest.mark.asyncio
@pytest.mark.parametrize("who", ["person", "account"])
@pytest.mark.parametrize("creation", ["bound", "prebind", "waiting", "attention"])
async def test_a_session_whose_first_vm_is_being_made_is_deleted(
    db, cleanup_lineage_schema, monkeypatch, creation, who
):
    """``bound`` and ``prebind``: it was sent for after or before the agent came.
    ``waiting``: no node has room. ``attention``: it is not tried again by itself."""
    if creation == "waiting":
        thread_id, _policy, _override, made = await _initial_vm(
            db, monkeypatch, native=True
        )
        current = await _bind_protected_agent(db, thread_id)
        await _poll(db, made.vm_provisioner, current)
        source = await db.fetchrow(
            "SELECT * FROM vm_creation_retries WHERE thread_id=$1", thread_id
        )
    else:
        order = "prebind" if creation == "prebind" else "bound"
        current, source = await _failed_source(db, monkeypatch, order, abort_count=0)
    if creation == "attention":
        assert "attention" == await creation_fails(
            db, source["request_id"], outcome="blocked", reason="disk_unusable"
        )
    _installation(db, monkeypatch, SimpleNamespace())

    # Its agent has to stop, and says so later.
    assert await _deletes(db, str(current["id"]), who) == ENDING

    await _has_begun(db, str(current["id"]), source["request_id"])


@pytest.mark.asyncio
@pytest.mark.parametrize("who", ["person", "account"])
async def test_an_end_leaves_the_record_of_a_vm_that_is_being_made(
    db, cleanup_lineage_schema, monkeypatch, who
):
    """The database calls that creation off only while the record is the one that Begin
    has captured. The deletion of an account ends each Session first."""
    current, source = await _failed_source(db, monkeypatch, "bound", abort_count=0)
    _installation(db, monkeypatch, SimpleNamespace())
    thread = dict(await db.get_thread(str(current["id"])))
    operations = controls.stale_agent_detector_dependencies(
        main.app.state.resources
    ).thread_retirement_operations()

    how = {"by_a_person" if who == "person" else "ahead_of_permanent_delete": True}
    answer = await operations.end_thread_flow(
        str(current["id"]), thread, permanent=False, force=True, **how
    )

    assert answer == ENDING | {"retirement_permanent": False}
    assert await db.fetchval(
        "SELECT public.valid_thread_vm_creation_retirement_source(c,true) "
        "FROM vm_creation_retries c WHERE request_id=$1",
        source["request_id"],
    )


async def _resumes(db, monkeypatch):
    """Its VM is gone, and the next one is being made on the disk that was kept."""
    case, physical, current, suspension = await retained_resume(
        db, monkeypatch, ready=True, marker=False, bind=True
    )
    thread_id = str(case["thread_id"])
    await ensure_session_workspace(
        thread_id,
        db=db,
        provisioner=None,
        suspension=suspension,
        expected_runtime_generation=str(current["runtime_generation"]),
    )
    source = await db.fetchrow(
        "SELECT * FROM vm_creation_retries WHERE thread_id=$1 AND request_id<>$2",
        case["thread_id"],
        case["request_id"],
    )
    assert source["expected_pvc_uid"] == UUID(case["pvc_uid"])
    return case, physical, current, source


@pytest.mark.asyncio
@pytest.mark.parametrize("who", ["person", "account"])
async def test_a_delete_during_a_resume_takes_the_disk_that_was_kept(
    db, cleanup_lineage_schema, monkeypatch, who
):
    case, physical, current, source = await _resumes(db, monkeypatch)
    thread_id = str(case["thread_id"])
    _installation(
        db,
        monkeypatch,
        physical,
        pvc_uid=case["pvc_uid"],
        made_by=str(case["generation"]),
    )
    assert await _deletes(db, thread_id, who) == ENDING
    thread = await _has_begun(db, thread_id, source["request_id"])
    assert not physical.purged

    retirement = {
        "generation": str(thread["runtime_generation"]),
        "token": str(thread["runtime_retirement_token"]),
    }
    # The creation is called off, and the agent says that it has stopped.
    settled = await VMCreationRetryStore(db).settle_never_issued(
        request_id=str(source["request_id"])
    )
    assert settled["settled"]
    assert await db.acknowledge_pinned_thread_local_quiescence(
        thread_id, **await _current_zero_arguments(db, current, retirement)
    )
    # Its Pod can be deleted.
    monkeypatch.setattr(
        PinnedRetirementOperations, "_stop_captured_retirement_agent", AsyncMock()
    )
    for _ in range(3):
        await _deletes(db, thread_id, who)
        if await db.get_thread(thread_id) is None:
            break

    # The fake releases only the VM and the disk that the first End has recorded.
    assert await db.get_thread(thread_id) is None
    assert physical.purged


@pytest.mark.asyncio
@pytest.mark.parametrize("who", ["person", "account"])
async def test_a_delete_during_a_resume_leaves_somebodys_files(
    db, cleanup_lineage_schema, monkeypatch, who
):
    """A claim with files has the name of its disk now."""
    case, physical, _current, source = await _resumes(db, monkeypatch)
    thread_id = str(case["thread_id"])
    _installation(db, monkeypatch, physical, pvc_uid=str(uuid4()))
    before = dict(await db.get_thread(thread_id))

    if who == "person":
        with pytest.raises(HTTPException) as answer:
            await _deletes(db, thread_id)
        assert (answer.value.status_code, answer.value.detail["code"]) == (
            409,
            "vm_disk_unknown",
        )
    else:
        assert await _deletes(db, thread_id, who) is None

    assert dict(await db.get_thread(thread_id)) == before
    assert not physical.purged
