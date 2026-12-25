"""A Session that slept can be ended and deleted, asleep and after its wake.

On real PostgreSQL. The sleep, the wake and the Delete are those of the product;
the cluster is faked. The same for Jobs: test_vm_idle_delete_evidence_real_postgres.
"""
# ruff: noqa: F811 -- imported pytest fixtures and their parameter names

from __future__ import annotations

import asyncio
import contextlib
import json
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import UUID, uuid4

import asyncpg
import pytest
from fastapi import HTTPException

from orchestrator import main
from orchestrator.application import controls
from orchestrator.services import agent_provisioner as agent_module
from orchestrator.services import vm_resource_thread_cleanup as thread_cleanup
from orchestrator.services.vm_idle_lifecycle import (
    VMIdleLifecycleService,
    VMIdleLifecycleStore,
)
from orchestrator.services.vm_provisioner import VMTeardownResult
from orchestrator.services.vm_thread_network import document
from tests import test_vm_session_end_after_idle_wake_real_postgres as wakes
from tests import test_vm_thread_adopted_without_quotas_delete_real_postgres as adopted
from tests import test_vm_thread_retained_disk_purge_real_postgres as retained
from tests._vm_delete_proofs_before import compared
from tests.test_session_delete_while_its_vm_is_made_real_postgres import _installation
from tests.test_vm_resource_thread_cleanup_real_postgres import operations
from tests.test_vm_session_end_after_idle_wake_real_postgres import (
    adopted_source,
    end_after_wake,
    publish_ready,
    sleep_session,
    wake_session,
)
from tests.test_vm_session_followups_integration_real_postgres import (
    charged_bound_ready,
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

from tests.test_vm_upgrade_abort_purged_end_real_postgres import (
    VmAndDiskGone,
    charge_state,
    failed_upgrade,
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


async def charged_asleep_session(db, monkeypatch):
    """The same with quotas: its sleep gives the room back."""
    case, _current = await charged_bound_ready(db, monkeypatch)
    thread_id = case["thread_id"]
    operation = await sleep_session(db, monkeypatch, thread_id)
    source = await db.fetchrow(
        "SELECT * FROM vm_creation_retries WHERE request_id=$1", case["request_id"]
    )
    assert await charge_of(db, source) == "released"
    return await db.get_thread(str(thread_id)), operation, source


async def charge_of(db, source):
    return await db.fetchval(
        "SELECT string_agg(state,',') FROM vm_resource_reservations WHERE request_id=$1",
        source["request_id"],
    )


def stop_of(candidate, disk):
    """What the controller proves about a stopped VM and its disk."""
    named = {"purge_disk", thread_cleanup.DISK_PURGED_BY_UPGRADE_ABORT}
    return {
        "version": 1,
        "kind": "vm_cleanup_physical_stop",
        **{key: value for key, value in candidate.items() if key not in named},
        "vm_absent": True,
        "vmi_absent": True,
        "launcher_absent": True,
        "same_generation_replacement": False,
        "controller_authenticated": True,
        "pvc_disposition": disk,
    }


class Cluster:
    """The VM on record is gone, or goes when it is told. Its disk stays until then.
    No agent runs."""

    def __init__(self, db, monkeypatch, thread):
        self.db, self.vm = db, document(thread["metadata"])["vm"]
        self.owner, self.disk, self.asked = str(thread["id"]), True, []
        _installation(
            db,
            monkeypatch,
            self,
            pvc_uid=self.vm["rootdisk_pvc_uid"],
            made_by=self.vm["provision_generation"],
        )
        agents = SimpleNamespace(
            is_available=True,
            delete_agent_pod_exact=AsyncMock(return_value=True),
            agent_pod_authority=AsyncMock(return_value="exact_absent"),
            retire_historical_claimant_pod_exact=AsyncMock(return_value=True),
        )
        monkeypatch.setattr(agent_module, "agent_provisioner", agents)

    async def vm_takes_its_disk(self, _owner, _identity):
        return False

    async def rootdisk_went_with_vm(self, _kind, _owner):
        return False

    async def release_vm_captured(self, owner, identity, **kwargs):
        assert (owner, identity.vm_uid, identity.rootdisk_pvc_uid) == (
            self.owner,
            self.vm["vm_uid"],
            self.vm["rootdisk_pvc_uid"],
        )
        self.asked.append(kwargs["purge_disk"])
        self.disk = self.disk and not kwargs["purge_disk"]
        assert await self.db.record_managed_repository_workspace_process_zero(
            owner,
            owner_kind="thread",
            scope="vm",
            provisioner="vm",
            runtime_incarnation=identity.provision_generation,
        )
        await self.db.merge_thread_vm_context_if_provision_generation(
            owner, identity.provision_generation, {"status": "deleted"}
        )
        return VMTeardownResult("completed", True)

    async def attest_vm_cleanup_stop(self, candidate):
        if candidate["purge_disk"]:
            assert not self.disk
            return stop_of(candidate, "purged")
        return stop_of(candidate, "retained" if self.disk else "missing")


async def click(db, thread, *, delete=False):
    """End or Delete as the route calls it, until it is through or changes nothing."""
    flow = controls.thread_retirement_operations(
        main.app.state.resources
    ).end_thread_flow
    thread_id, answer = str(thread["id"]), {"status": "ending"}
    for _ in range(4):
        current = await db.get_thread(thread_id)
        if current is None or answer["status"] != "ending":
            break
        answer = await flow(thread_id, dict(current), permanent=delete, force=False)
    return answer["status"]


async def in_its_sleep(db, setup, monkeypatch, state):
    if state == "with_quotas":
        return await charged_asleep_session(db, monkeypatch)
    if state != "slept_again":
        thread, operation, source = await asleep_session(db, setup, monkeypatch)
    else:
        thread, _first, _waking, source, _ = await end_after_wake(
            db, setup, monkeypatch, mode="awake"
        )
        operation = await sleep_session(db, monkeypatch, thread["id"])
        thread = await db.get_thread(str(thread["id"]))
    if state == "wake_asked":
        assert await VMIdleLifecycleStore(db).request_thread_wake(
            str(thread["id"]), execution_requested=True
        )
    return thread, operation, source


SLEEPS = pytest.mark.parametrize(
    "state", ["asleep", "wake_asked", "slept_again", "with_quotas"]
)


@pytest.mark.asyncio
@SLEEPS
async def test_a_sleeping_session_is_ended_and_then_deleted(
    db, setup, monkeypatch, state
):
    thread, operation, source = await in_its_sleep(db, setup, monkeypatch, state)
    cluster = Cluster(db, monkeypatch, thread)
    charge = await charge_of(db, source)

    assert await click(db, thread) == "ended"

    ended = await db.get_thread(str(thread["id"]))
    assert ended["status"] == "ended" and cluster.disk and True not in cluster.asked
    assert await charge_of(db, source) == charge
    # An open sleep would hold the Delete, and the next Resume.
    sleep = await db.fetchrow(
        "SELECT phase,closed_at FROM vm_idle_operations WHERE id=$1", operation["id"]
    )
    assert sleep["phase"] == "superseded" and sleep["closed_at"] is not None
    authority = await db.fetchrow(
        "SELECT * FROM vm_resource_thread_cleanup_authorities WHERE request_id=$1",
        source["request_id"],
    )
    assert authority["reservation_id"] is None and authority["purge_disk"] is False

    assert await click(db, thread, delete=True) == "deleted"

    assert not cluster.disk
    proof = await proof_of_the_deleted(db, thread)
    assert proof["kind"] == "retained_vm_disk_purge"
    assert proof["compute_cleanup_admission_id"] == str(
        authority["cleanup_admission_id"]
    )


@pytest.mark.asyncio
@SLEEPS
async def test_a_session_that_was_ended_in_its_sleep_is_resumed_on_its_disk(
    db, setup, monkeypatch, state
):
    thread, _operation, _source = await in_its_sleep(db, setup, monkeypatch, state)
    cluster, thread_id = Cluster(db, monkeypatch, thread), str(thread["id"])
    assert await click(db, thread) == "ended"

    assert await db.resume_thread(thread_id)

    assert (await db.get_thread(thread_id))["status"] == "created"
    [kept] = await db.fetch(
        "SELECT retained_vm->>'rootdisk_pvc_uid' AS disk "
        "FROM vm_thread_retained_resumes WHERE thread_id=$1",
        thread["id"],
    )
    assert kept["disk"] == cluster.vm["rootdisk_pvc_uid"] and cluster.disk

    assert await click(db, thread, delete=True) == "deleted"
    assert not cluster.disk


def the_orchestrator_says_missing(monkeypatch):
    """For a clean-up that was to keep the disk, and for no other."""
    monkeypatch.setattr(
        thread_cleanup,
        "cleanup_stop_pvc_disposition",
        lambda candidate: "purged" if candidate["purge_disk"] else "missing",
        raising=False,
    )


async def cannot_be_resumed(db, thread_id):
    with pytest.raises(asyncpg.CheckViolationError, match="predecessor unproven"):
        await db.resume_thread(str(thread_id))
    assert (await db.get_thread(str(thread_id)))["status"] == "ended"
    assert not await db.fetchval("SELECT count(*) FROM vm_thread_retained_resumes")


@pytest.mark.asyncio
@SLEEPS
async def test_a_sleeping_session_whose_disk_is_gone_ends_and_is_deleted(
    db, setup, monkeypatch, state
):
    thread, _operation, _source = await in_its_sleep(db, setup, monkeypatch, state)
    cluster = Cluster(db, monkeypatch, thread)
    cluster.disk = False
    the_orchestrator_says_missing(monkeypatch)

    assert await click(db, thread) == "ended"
    # There is nothing to start again on, and a new disk would hide that.
    await cannot_be_resumed(db, thread["id"])
    assert await click(db, thread, delete=True) == "deleted"

    assert (await proof_of_the_deleted(db, thread))["kind"] == "retained_vm_disk_purge"


class DiskIsGone(VmAndDiskGone):
    """The VM ran until the End, and its disk vanished under it."""

    def __init__(self, db, case, purged="purged"):
        super().__init__(db, case)
        self.purged = purged

    async def attest_vm_cleanup_stop(self, candidate):
        return stop_of(candidate, self.purged if candidate["purge_disk"] else "missing")


@pytest.mark.asyncio
async def test_with_a_charge_a_missing_disk_does_not_hold_the_end(db, monkeypatch):
    case = await failed_upgrade(db, monkeypatch, abort=None)
    the_orchestrator_says_missing(monkeypatch)
    thread_id, retirement = str(case["thread_id"]), case["retirement"]

    await operations(db, DiskIsGone(db, case)).cleanup_pinned_thread_retirement(
        retirement, cleanup_agent_pod=False
    )

    assert await charge_state(db, case) == "released"
    assert await db.settle_pinned_thread_retirement(
        thread_id, token=retirement["token"], generation=retirement["generation"]
    )
    await cannot_be_resumed(db, thread_id)
    permanent = await retained.permanent_begin(db, case)
    await operations(db, DiskIsGone(db, case)).cleanup_pinned_thread_retirement(
        permanent, cleanup_agent_pod=False
    )
    await db.delete_thread(
        thread_id,
        expected_runtime_retirement_token=permanent["token"],
        expected_runtime_generation=permanent["generation"],
    )
    assert await db.get_thread(thread_id) is None


@pytest.mark.asyncio
async def test_a_purge_never_says_that_the_disk_is_missing(db, monkeypatch):
    case = await failed_upgrade(db, monkeypatch, abort=None, permanent=True)
    monkeypatch.setattr(
        thread_cleanup, "cleanup_stop_pvc_disposition", lambda _candidate: "missing"
    )

    with pytest.raises(asyncpg.CheckViolationError, match="cleanup stop unproven"):
        await operations(
            db, DiskIsGone(db, case, purged="missing")
        ).cleanup_pinned_thread_retirement(case["retirement"], cleanup_agent_pod=False)

    assert await charge_state(db, case) == "teardown"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "changed",
    [
        {"provision_generation": str(uuid4())},
        {"vm_uid": str(uuid4())},
        {"pvc_uid": str(uuid4())},
        {"vm_absent": False},
        {"controller_authenticated": False},
        {"pvc_disposition": "lost"},
    ],
    ids=lambda changed: next(iter(changed)),
)
async def test_a_missing_disk_needs_the_proven_stop_of_its_own_vm(
    db, setup, monkeypatch, changed
):
    thread, _operation, source = await asleep_session(db, setup, monkeypatch)
    cluster = Cluster(db, monkeypatch, thread)
    cluster.disk = False
    the_orchestrator_says_missing(monkeypatch)
    assert await click(db, thread) == "ended"
    holds = (
        "SELECT validate_vm_thread_cleanup_stop(a,s,true) "
        "FROM vm_resource_thread_cleanup_authorities a "
        "JOIN vm_resource_thread_cleanup_stops s USING(cleanup_admission_id) "
        "WHERE a.request_id=$1"
    )
    assert await db.fetchval(holds, source["request_id"])
    async with db.acquire() as conn, conn.transaction():
        await conn.execute("SET LOCAL session_replication_role=replica")
        await conn.execute(
            "UPDATE vm_resource_thread_cleanup_stops SET stop_evidence="
            "stop_evidence||$1::jsonb",
            json.dumps(changed),
        )

    with pytest.raises(asyncpg.CheckViolationError, match="cleanup stop unproven"):
        await db.fetchval(holds, source["request_id"])
    asked = list(cluster.asked)
    with pytest.raises(HTTPException) as answer:
        await click(db, thread, delete=True)
    assert answer.value.status_code == 503 and cluster.asked == asked
    assert await db.get_thread(str(thread["id"])) is not None


@pytest.mark.asyncio
@SLEEPS
async def test_a_sleeping_session_is_deleted_at_once(db, setup, monkeypatch, state):
    thread, operation, _source = await in_its_sleep(db, setup, monkeypatch, state)
    cluster = Cluster(db, monkeypatch, thread)

    assert await click(db, thread, delete=True) == "deleted"

    assert not cluster.disk
    proof = await proof_of_the_deleted(db, thread)
    assert proof["kind"] == "idle_vm_cleanup"
    assert proof["idle_operation_id"] == str(operation["id"])


@pytest.mark.asyncio
@pytest.mark.parametrize("how", ["deleted", "ended_then_deleted"])
@pytest.mark.parametrize("noted", [True, False], ids=["noted", "not_noted"])
async def test_a_session_whose_agent_never_came_after_the_wake(
    db, setup, monkeypatch, noted, how
):
    """Its VM is ready again. The wake is over only when an agent has come."""
    thread, operation, original = await asleep_session(db, setup, monkeypatch)
    if noted:
        await wake_session(
            db, setup, monkeypatch, thread["id"], original, execution=True
        )
    else:
        with monkeypatch.context() as wake:
            wake.setattr(VMIdleLifecycleStore, "mark_thread_wake_ready", never)
            with pytest.raises(NeverReady):
                await wake_session(
                    db, setup, wake, thread["id"], original, execution=True
                )
    assert not await VMIdleLifecycleStore(db).finish_thread_wake(str(operation["id"]))
    thread = await db.get_thread(str(thread["id"]))
    cluster = Cluster(db, monkeypatch, thread)

    if how == "ended_then_deleted":
        assert await click(db, thread) == "ended"
        assert cluster.disk
    assert await click(db, thread, delete=True) == "deleted"

    assert not cluster.disk
    # Deleted at once, it is the proof of any VM that ran: this one is stopped too.
    assert (await proof_of_the_deleted(db, thread))["kind"] == (
        "nonquota_adopted_vm_cleanup" if how == "deleted" else "retained_vm_disk_purge"
    )


async def never(*_args, **_kwargs):
    raise NeverReady


DAMAGE = {
    "another_vm": "UPDATE vm_idle_operations SET vm_uid=gen_random_uuid()",
    "another_disk": "UPDATE vm_idle_operations SET pvc_uid=gen_random_uuid()",
    "another_generation": (
        "UPDATE vm_idle_operations SET provision_generation=gen_random_uuid()"
    ),
    "the_stop_of_its_vm": (
        "UPDATE vm_idle_operations SET stop_verified_at=NULL,stop_evidence=NULL"
    ),
    "the_stop_of_its_agent": (
        "UPDATE vm_idle_operations SET thread_agent_stop_verified_at=NULL,"
        "thread_agent_stop_evidence=NULL"
    ),
    "woken": "UPDATE vm_idle_operations SET phase='ready',closed_at=now()",
    "the_wake_made_a_vm": (
        "UPDATE vm_idle_operations SET wake_id=gen_random_uuid(),"
        "wake_request_id=gen_random_uuid(),wake_generation=provision_generation"
    ),
    "a_charge_is_held": (
        "UPDATE vm_resource_reservations SET state='active',released_at=NULL,"
        "release_evidence=NULL"
    ),
    "it_waits_for_room": "UPDATE vm_resource_waiters SET state='admitted'",
}


@pytest.mark.asyncio
@pytest.mark.parametrize("damage", list(DAMAGE)[:7])
async def test_an_end_needs_the_proven_stop_of_exactly_this_sleep(
    db, setup, monkeypatch, caplog, damage
):
    thread, _operation, _source = await asleep_session(db, setup, monkeypatch)
    cluster = Cluster(db, monkeypatch, thread)
    async with db.acquire() as conn, conn.transaction():
        await conn.execute("SET LOCAL session_replication_role=replica")
        await conn.execute(DAMAGE[damage])

    with pytest.raises(HTTPException) as answer:
        await click(db, thread)

    assert answer.value.status_code == 503
    assert "VM thread cleanup source identity changed" in caplog.text
    assert (await db.get_thread(str(thread["id"])))["status"] == "suspended"
    assert cluster.asked == [] and cluster.disk


@pytest.mark.asyncio
@pytest.mark.parametrize("damage", DAMAGE)
async def test_with_quotas_it_needs_that_the_charge_was_given_back(
    db, monkeypatch, damage
):
    thread, _operation, source = await charged_asleep_session(db, monkeypatch)
    Cluster(db, monkeypatch, thread)
    assert await click(db, thread) == "ended"
    proven = (
        "SELECT valid_vm_thread_slept_cleanup_source(a,r) "
        "FROM vm_resource_thread_cleanup_authorities a "
        "JOIN vm_creation_retries r USING(request_id) WHERE request_id=$1"
    )
    assert await db.fetchval(proven, source["request_id"]) is True

    async with db.acquire() as conn, conn.transaction():
        await conn.execute("SET LOCAL session_replication_role=replica")
        await conn.execute(DAMAGE[damage])
        assert await conn.fetchval(proven, source["request_id"]) is False


# --- a Delete that came before the sleep was complete --------------------------


@contextlib.asynccontextmanager
async def falling_asleep(db, setup, monkeypatch, step):
    """The sleep of a Session stands before ``step`` until ``go_on``."""
    current, source = await adopted_source(db, setup, monkeypatch)
    await publish_ready(db, current["id"], source)
    owner = VMIdleLifecycleStore if step == "complete_release" else type(db)
    real, reached, go = getattr(owner, step), asyncio.Event(), asyncio.Event()

    async def stands(self, *args, **kwargs):
        if not reached.is_set():
            reached.set()
            await go.wait()
        return await real(self, *args, **kwargs)

    monkeypatch.setattr(owner, step, stands)
    sleep = asyncio.create_task(sleep_session(db, monkeypatch, current["id"]))
    there = asyncio.create_task(reached.wait())
    await asyncio.wait({sleep, there}, return_when=asyncio.FIRST_COMPLETED)
    assert reached.is_set(), await sleep

    async def go_on():
        go.set()
        return await sleep

    try:
        yield await db.get_thread(str(current["id"])), go_on
    finally:
        there.cancel()
        sleep.cancel()


async def hold_the_sleep(db, thread):
    await db.execute(
        "UPDATE vm_idle_operations SET phase='release_held',"
        "reason='physical_stop_unproven' WHERE owner_id=$1",
        thread["id"],
    )


async def deleted_before_its_sleep(db, setup, monkeypatch, *, held=False):
    """Its VM stops just now, and a person deletes it. Then the sleep is complete."""
    async with falling_asleep(
        db, setup, monkeypatch, "settle_pinned_thread_retirement"
    ) as (thread, go_on):
        if held:
            await hold_the_sleep(db, thread)
        cluster = Cluster(db, monkeypatch, thread)
        flow = controls.thread_retirement_operations(main.app.state.resources)
        answer = await flow.end_thread_flow(
            str(thread["id"]), dict(thread), permanent=True, force=False
        )
        assert answer["status"] == "ending" and cluster.disk and cluster.asked == []
        operation = await go_on()
    noted = await db.fetchrow(
        "SELECT * FROM vm_idle_operations WHERE id=$1", operation["id"]
    )
    asleep = await db.get_thread(str(thread["id"]))
    assert noted["phase"] == "suspended"
    assert noted["thread_terminal_intent_generation"] == thread["runtime_generation"]
    assert asleep["runtime_generation"] != thread["runtime_generation"]
    return asleep, noted, cluster, flow


@pytest.mark.asyncio
@pytest.mark.parametrize("held", [False, True], ids=["releasing", "release_held"])
async def test_a_delete_that_came_before_the_sleep_was_complete_is_finished(
    db, setup, monkeypatch, held
):
    """In the background, also when no Session is put to sleep any more."""
    thread, operation, cluster, flow = await deleted_before_its_sleep(
        db, setup, monkeypatch, held=held
    )
    monkeypatch.setenv("WORKSPACE_IDLE_RELEASE_ENABLED", "false")
    service = VMIdleLifecycleService(db, cluster, None, thread_retirement=flow)

    await service.reconcile_once()

    proof = await proof_of_the_deleted(db, thread)
    assert proof["kind"] == "idle_vm_cleanup"
    assert proof["idle_operation_id"] == str(operation["id"])
    assert cluster.asked == [True] and not cluster.disk
    assert await db.fetchval(
        "SELECT closed_at IS NOT NULL FROM vm_idle_operations WHERE id=$1",
        operation["id"],
    )


async def sleep_proves_the_delete(db, thread, retirement, *damage):
    """What the row of the Session could be deleted on, with this damage."""
    async with db.acquire() as conn:
        looked = conn.transaction()
        await looked.start()
        try:
            await conn.execute("SET LOCAL session_replication_role=replica")
            await conn.execute(
                "INSERT INTO thread_runtime_retirement_outcomes(thread_id,"
                "runtime_generation,retirement_token,agent_id,runtime_attach_token,"
                "disposition,permanent,outcome) SELECT id,runtime_generation,"
                "runtime_retirement_token,agent_id,runtime_attach_token,'ended',true,"
                "'deleted' FROM threads WHERE id=$1 AND runtime_retirement_token=$2",
                thread["id"],
                UUID(str(retirement["token"])),
            )
            if damage:
                await conn.execute(*damage)
            return await conn.fetchval(
                "SELECT vm_thread_creation_idle_delete_evidence(t) IS NOT NULL "
                "FROM threads t WHERE id=$1",
                thread["id"],
            )
        finally:
            await looked.rollback()


NOT_THIS_DELETE = {
    "of_another_generation": (
        "UPDATE vm_idle_operations SET "
        "thread_terminal_intent_generation=gen_random_uuid()"
    ),
    "not_noted": (
        "UPDATE vm_idle_operations SET thread_terminal_intent_at=NULL,"
        "thread_terminal_intent_generation=NULL"
    ),
    "an_end": (
        "UPDATE threads SET runtime_retirement_permanent=FALSE,"
        "runtime_retirement_external_cleanup=NULL "
        "WHERE runtime_retirement_token IS NOT NULL"
    ),
    "the_sleep_is_not_complete": "UPDATE vm_idle_operations SET phase='release_held'",
    "its_vm_may_run": (
        "UPDATE vm_idle_operations SET stop_verified_at=NULL,stop_evidence=NULL"
    ),
    "its_agent_may_run": (
        "UPDATE vm_idle_operations SET thread_agent_stop_verified_at=NULL,"
        "thread_agent_stop_evidence=NULL"
    ),
    "the_sleep_was_given_back": (
        "UPDATE vm_idle_operations SET phase='superseded',closed_at=now()"
    ),
    "it_woke": "UPDATE vm_idle_operations SET phase='ready',closed_at=now()",
}


@pytest.mark.asyncio
@pytest.mark.parametrize("damage", NOT_THIS_DELETE)
async def test_that_delete_rests_on_exactly_this_sleep(db, setup, monkeypatch, damage):
    thread, _operation, _cluster, _flow = await deleted_before_its_sleep(
        db, setup, monkeypatch
    )
    retirement = await cleaned_retirement(db, thread, permanent=True)
    assert await sleep_proves_the_delete(db, thread, retirement) is True

    assert (
        await sleep_proves_the_delete(db, thread, retirement, NOT_THIS_DELETE[damage])
        is False
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("since", ["woke_and_ran", "slept_again"])
async def test_a_delete_does_not_rest_on_an_earlier_sleep(
    db, setup, monkeypatch, since
):
    """The files of the time after it would go with no proof that their VM stopped."""
    if since == "woke_and_ran":
        thread, slept, _waking, _source, _ = await end_after_wake(
            db, setup, monkeypatch, mode="awake"
        )
        # As if that sleep were still open, with a Delete noted on it.
        damage = (
            "UPDATE vm_idle_operations SET phase='suspended',closed_at=NULL,"
            "thread_terminal_intent_at=now(),"
            "thread_terminal_intent_generation=thread_runtime_generation WHERE id=$1",
            slept["id"],
        )
    else:
        thread, second, _source = await in_its_sleep(db, setup, monkeypatch, since)
        await begin_delete(db, thread)
        # The Delete was noted under the generation that the first sleep stopped.
        damage = (
            "UPDATE vm_idle_operations SET thread_terminal_intent_generation="
            "(SELECT thread_runtime_generation FROM vm_idle_operations o "
            "WHERE o.owner_id=$2 AND o.id<>$1) WHERE id=$1",
            second["id"],
            thread["id"],
        )
    retirement = await cleaned_retirement(db, thread, permanent=True)
    assert await sleep_proves_the_delete(db, thread, retirement) is True

    assert await sleep_proves_the_delete(db, thread, retirement, *damage) is False
