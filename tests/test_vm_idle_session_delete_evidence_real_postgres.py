"""A Session that slept can be deleted without an End before it.

On real PostgreSQL. The sleep, the wake and the Delete are those of the product;
the cluster is faked. The same for Jobs: test_vm_idle_delete_evidence_real_postgres.
"""
# ruff: noqa: F811 -- imported pytest fixtures and their parameter names

from __future__ import annotations

import json

import asyncpg
import pytest

from orchestrator.services.vm_idle_lifecycle import VMIdleLifecycleStore
from orchestrator.services.vm_thread_network import document
from tests import test_vm_session_end_after_idle_wake_real_postgres as wakes
from tests import test_vm_thread_adopted_without_quotas_delete_real_postgres as adopted
from tests import test_vm_thread_retained_disk_purge_real_postgres as retained
from tests._vm_delete_proofs_before import compared
from tests.test_vm_session_end_after_idle_wake_real_postgres import (
    adopted_source,
    end_after_wake,
    publish_ready,
    sleep_session,
    wake_session,
)
from tests.test_vm_thread_adopted_without_quotas_delete_real_postgres import (
    _base_db,  # noqa: F401
    _schema_applied,  # noqa: F401
    cleaned_retirement,
    db as _db,
    pg_dsn,  # noqa: F401
    setup as _setup,
    thread_schema,  # noqa: F401
)

db = _db
setup = _setup


async def asleep_session(db, setup, monkeypatch):
    current, source = await adopted_source(db, setup, monkeypatch)
    await publish_ready(db, current["id"], source)
    operation = await sleep_session(db, monkeypatch, current["id"])
    return await db.get_thread(str(current["id"])), operation, source


async def begin_delete(db, thread):
    """Delete notes itself on an open sleep first, so that no wake begins any more."""
    assert (
        await db.reserve_pinned_thread_idle_terminal_end(str(thread["id"]))
        == "ready_for_destructive_retirement"
    )


async def delete(db, thread, retirement):
    await db.delete_thread(
        str(thread["id"]),
        expected_runtime_generation=retirement["generation"],
        expected_runtime_retirement_token=retirement["token"],
    )


async def proof_of_the_deleted(db, thread):
    """What PostgreSQL took as the proof. It exists only from the Delete on."""
    assert await db.get_thread(str(thread["id"])) is None
    owner = await db.fetchrow(
        "SELECT live_thread_id,deleted_at,deletion_receipt "
        "FROM vm_thread_creation_owners WHERE thread_id=$1",
        thread["id"],
    )
    assert owner["live_thread_id"] is None and owner["deleted_at"] is not None
    return json.loads(owner["deletion_receipt"])


@pytest.mark.asyncio
@pytest.mark.parametrize("state", ["asleep", "woken_with_agent"])
async def test_session_delete_evidence(db, setup, monkeypatch, state):
    if state == "asleep":
        thread, operation, source = await asleep_session(db, setup, monkeypatch)
        await begin_delete(db, thread)
    else:
        thread, operation, _waking, source, _ = await end_after_wake(
            db, setup, monkeypatch, mode="awake"
        )
        assert thread["agent_id"] is not None
    retirement = await cleaned_retirement(db, thread, permanent=True)

    await delete(db, thread, retirement)

    proof = await proof_of_the_deleted(db, thread)
    assert proof["kind"] == "idle_vm_cleanup"
    assert proof["request_id"] == str(source["request_id"])
    assert proof["idle_operation_id"] == str(operation["id"])
    assert proof["retirement_token"] == retirement["token"]


@pytest.mark.asyncio
async def test_a_wake_that_asked_for_no_vm_does_not_hold_the_delete(
    db, setup, monkeypatch
):
    """Somebody opened the Session, and deleted it before its VM was asked for."""
    thread, operation, _source = await asleep_session(db, setup, monkeypatch)
    assert await VMIdleLifecycleStore(db).request_thread_wake(
        str(thread["id"]), execution_requested=True
    )
    await begin_delete(db, thread)
    retirement = await cleaned_retirement(db, thread, permanent=True)

    await delete(db, thread, retirement)

    proof = await proof_of_the_deleted(db, thread)
    assert proof["idle_operation_id"] == str(operation["id"])


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "missing",
    [
        "stop_verified_at=NULL,stop_evidence=NULL",
        "thread_agent_stop_verified_at=NULL,thread_agent_stop_evidence=NULL",
        "thread_terminal_intent_generation=gen_random_uuid()",
        "vm_uid=gen_random_uuid()",
        "pvc_uid=gen_random_uuid()",
    ],
    ids=["vm_stop", "agent_stop", "intent", "vm", "disk"],
)
async def test_session_evidence_needs_both_stops(db, setup, monkeypatch, missing):
    """The VM stopped and the agent stopped, of exactly this sleep."""
    thread, operation, _source = await asleep_session(db, setup, monkeypatch)
    await begin_delete(db, thread)
    retirement = await cleaned_retirement(db, thread, permanent=True)
    async with db.acquire() as conn, conn.transaction():
        await conn.execute("SET LOCAL session_replication_role=replica")
        await conn.execute(
            f"UPDATE vm_idle_operations SET {missing} WHERE id=$1", operation["id"]
        )

    with pytest.raises(asyncpg.CheckViolationError, match="lacks settled"):
        await delete(db, thread, retirement)
    assert await db.get_thread(str(thread["id"])) is not None


class NeverReady(Exception):
    pass


@pytest.mark.asyncio
async def test_a_wake_vm_that_never_got_ready_may_be_cleaned(db, setup, monkeypatch):
    """The wake made its VM, and before it was reachable the person ended."""
    thread, operation, original = await asleep_session(db, setup, monkeypatch)

    async def never(*_args):
        raise NeverReady

    monkeypatch.setattr(wakes, "publish_ready", never)
    with pytest.raises(NeverReady):
        await wake_session(
            db, setup, monkeypatch, thread["id"], original, execution=True
        )
    source = await db.fetchrow(
        "SELECT * FROM vm_creation_retries WHERE thread_wake_operation_id=$1",
        operation["id"],
    )
    assert source["state"] == "succeeded" and source["ready_at"] is None
    thread = await db.get_thread(str(thread["id"]))
    assert document(thread["metadata"])["vm"]["vm_uid"] == str(
        source["observed_vm_uid"]
    )

    retirement = await cleaned_retirement(db, thread, permanent=False)

    authority = await db.fetchrow(
        "SELECT * FROM vm_resource_thread_cleanup_authorities WHERE request_id=$1",
        source["request_id"],
    )
    assert authority["agent_id"] is None and authority["purge_disk"] is False
    assert await db.settle_pinned_thread_retirement(
        str(thread["id"]),
        token=retirement["token"],
        generation=retirement["generation"],
        final_status="ended",
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("scenario", ["deleted", "ended_then_deleted", "with_quotas"])
async def test_old_answers_are_unchanged(db, setup, monkeypatch, scenario):
    """The Deletes that worked before, each with the test that shows it."""
    async with compared(db) as answers:
        if scenario == "with_quotas":
            await retained.test_native_soft_then_permanent_end_preserves_old_compute_history(
                db, monkeypatch, True
            )
        else:
            await (
                adopted.test_adopted_nonquota_vm_permanent_delete_preserves_exact_audit(
                    db, setup, monkeypatch, scenario == "ended_then_deleted"
                )
            )
        assert await answers() > 0
