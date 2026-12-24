"""Real DB: a Session whose VM failed for good, and the way back from it.

Opening such a Session starts no agent (``session_vm_failure``). End lets go of
the failed VM and Resume then creates a new one, so after both the Session must
no longer count as failed.
"""

import pytest

from orchestrator.services.vm_creation_retry_store import VMCreationRetryStore
from orchestrator.services.vm_thread_initial import (
    initial_thread_vm_blocks_runtime,
    session_vm_failed_message,
    session_vm_failure,
)
from tests.test_pinned_vm_failed_initial_end_real_postgres import (
    _abort_and_rebind_same_pod,
    _begin,
    _failed_source,
    cleanup_lineage_schema,  # noqa: F401
    db as _db,
)
from tests.test_pinned_vm_legacy_failed_end_real_postgres import (
    _drop,
    _legacy_failed,
    _metadata,
)
from tests.test_vm_resource_thread_source_real_postgres import (
    _base_db,  # noqa: F401
    _schema_applied,  # noqa: F401
    pg_dsn,  # noqa: F401
    thread_schema,  # noqa: F401
)


db = _db


async def _end_and_resume(db, current, *, before_settle=None):
    thread_id = str(current["id"])
    retirement = await _begin(db, current, permanent=False)
    assert retirement["state"] == "pending", retirement
    assert await db.authorize_pinned_thread_retirement(
        thread_id,
        token=retirement["token"],
        generation=retirement["generation"],
        settle_status="ended",
    )
    if before_settle is not None:
        await before_settle()
    assert await db.settle_pinned_thread_retirement(
        thread_id,
        token=retirement["token"],
        generation=retirement["generation"],
        final_status="ended",
    )
    assert (await db.get_thread(thread_id))["status"] == "ended"
    assert await db.resume_thread(thread_id)
    return await db.get_thread(thread_id)


async def _can_create_a_new_vm(db, thread):
    assert thread["status"] == "created"
    assert "vm" not in _metadata(thread)
    assert not initial_thread_vm_blocks_runtime(thread)
    assert await session_vm_failure(thread, store=db) is None


@pytest.mark.asyncio
async def test_blocked_creation_is_a_failure_until_end_and_resume(db, monkeypatch):
    current, source = await _failed_source(db, monkeypatch, "bound", 0)
    # The agent gave up; the creation is still being worked on.
    current = await _abort_and_rebind_same_pod(db, current, rebind=False)
    assert await session_vm_failure(current, store=db) is None

    retries = VMCreationRetryStore(db)
    (claimed,) = [
        row
        for row in await retries.claim_due(limit=100)
        if str(row["request_id"]) == str(source["request_id"])
    ]
    assert await session_vm_failure(current, store=db) is None
    assert await retries.apply_observation(
        request_id=str(source["request_id"]),
        claim_token=str(claimed["claim_token"]),
        expected_revision=claimed["revision"],
        observation={"outcome": "blocked"},
    )
    failure = await session_vm_failure(current, store=db)
    assert failure == "VM creation paused because its result could not be verified."

    async def settle_source():
        assert await retries.settle_never_issued(
            request_id=str(source["request_id"])
        ) == {"settled": True, "disposition": "never_issued"}

    await _can_create_a_new_vm(
        db, await _end_and_resume(db, current, before_settle=settle_source)
    )


@pytest.mark.asyncio
async def test_legacy_failure_is_a_failure_until_end_and_resume(db, monkeypatch):
    current, _agent, generation, _marker = await _legacy_failed(
        db, monkeypatch, binding="warm"
    )
    current = await _abort_and_rebind_same_pod(db, current, rebind=False)
    failure = await session_vm_failure(current, store=db)
    assert failure == "VM create dispatch was not accepted"
    assert session_vm_failed_message(failure) == (
        "The VM of this session failed: VM create dispatch was not accepted. "
        "To try again with a new VM, end the session and resume it."
    )

    # End proves the failed generation absent first (vm_thread_legacy_absence).
    assert await _drop(db, current, generation)
    await _can_create_a_new_vm(
        db,
        await _end_and_resume(db, await db.get_thread(str(current["id"]))),
    )
