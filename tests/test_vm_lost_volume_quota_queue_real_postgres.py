"""VM quotas are on, and the volume of a kept disk is lost.

Its creation stops and says so. It does not hold up the other ones, and it goes
on when the volume is back. Real PostgreSQL, the real scan of the creations and
the real queue; the controller only says that it has got a request.
"""

from __future__ import annotations

import json
from types import SimpleNamespace
from uuid import uuid4

import pytest

from orchestrator.services.vm_creation_retry import VMCreationRetryService
from orchestrator.services.vm_creation_retry_store import VMCreationRetryStore
from orchestrator.services.vm_workspace_recovery_store import cleanup_intent_digest
from shared.vm_disk_unusable import DISK_UNUSABLE_TEXT
from shared.vm_lifecycle_auth import AUTH_FIELD, sign_payload
from tests.test_job_projection import redact
from tests.test_vm_resource_inventory_real_postgres import publish, successor
from tests.test_vm_resource_job_runtime_real_postgres import (
    _base_db,  # noqa: F401
    _db_fixture,  # noqa: F401
    _schema_applied,  # noqa: F401
    db,  # noqa: F401
    pg_dsn,  # noqa: F401
    postgres_db_fixture,  # noqa: F401
    runtime_schema,  # noqa: F401
    whole_schema,  # noqa: F401
)
from tests.test_vm_resource_thread_disposition_real_postgres import (
    retained_wake_partial,
)
from tests.test_vm_resource_whole_store_real_postgres import environment, waiter

SECRET = b"test-key"


class Installation:
    """A cluster with room for ten VMs, and the scan that asks for them."""

    def __init__(self, db, store, inventory, observed):  # noqa: F811
        self.db, self.store, self.inventory = db, store, inventory
        self.observed = observed
        self.disk = str(uuid4())
        self.asked = []
        self.service = VMCreationRetryService(
            db, SimpleNamespace(_http_client=self, _lifecycle_hmac_secret=SECRET)
        )

    async def post(self, path, *, json, timeout):
        assert path == "/vm-creation/create"
        assert await self.db.fetchval(
            "SELECT count(*)=1 FROM vm_resource_reservations r "
            "JOIN vm_resource_waiters w USING(request_id) "
            "WHERE COALESCE(w.job_id,w.thread_id)=$1::uuid AND r.state='reserved'",
            json["job_id"],
        )
        self.asked.append(json["job_id"])
        answer = sign_payload(
            {
                "job_id": json["job_id"],
                "provision_generation": json["provision_generation"],
                "status": "creation_pending",
                "reason": "creation_observation_pending",
            },
            direction="response",
            operation="creation_retry_create",
            secret=SECRET,
            correlation_id=json[AUTH_FIELD]["request_id"],
        )
        return SimpleNamespace(
            status_code=200, json=lambda: answer, raise_for_status=lambda: None
        )

    async def volume_is(self, phase):
        """The controller looks at the cluster again."""
        self.observed = successor(self.observed)
        (storage,) = self.observed["storage_classes"]
        volume = str(uuid4()) if phase == "Bound" else None
        self.observed["pvcs"] = [
            {
                "uid": self.disk,
                "name": "root",
                "pv_uid": volume,
                "pv_name": volume and "retained",
                "storage_class_uid": storage["uid"],
                "phase": phase,
            }
        ]
        self.observed["pvs"] = volume and [
            {
                "uid": volume,
                "name": "retained",
                "claim_uid": self.disk,
                "required_affinity": None,
            }
        ]
        self.observed["pvs"] = self.observed["pvs"] or []
        await publish(self.inventory, self.observed)

    async def kept(self, job, proposal):
        """The Job had a VM on this disk, and its clean-up kept it."""
        vm = {"provision_generation": str(uuid4()), "vm_uid": str(uuid4())}
        admission = uuid4()
        context = json.loads(
            await self.db.fetchval("SELECT context FROM jobs WHERE id=$1", job)
        )
        context["last_vm"] = {
            **vm,
            "identity_authenticated": True,
            "identity_provision_generation": vm["provision_generation"],
            "rootdisk_pvc_uid": self.disk,
        }
        await self.db.execute(
            "UPDATE jobs SET context=$2::jsonb WHERE id=$1", job, json.dumps(context)
        )
        await self.db.execute(
            "INSERT INTO managed_repository_process_zero_receipts"
            "(owner_kind,owner_id,scope,provisioner,runtime_incarnation) "
            "VALUES('job',$1,'vm','vm',$2)",
            job,
            vm["provision_generation"],
        )
        await self.db.execute(
            "INSERT INTO vm_workspace_cleanup_admissions"
            "(id,owner_kind,owner_id,pvc_uid,source,request_id,intent_digest,"
            "completed_at,outcome) VALUES($1,'job',$2,$3::uuid,'lifecycle_vm_reap',"
            "$4,$5,clock_timestamp(),'completed')",
            admission,
            job,
            self.disk,
            uuid4(),
            cleanup_intent_digest(
                {
                    "owner_kind": "job",
                    "owner_id": str(job),
                    **vm,
                    "pvc_uid": self.disk,
                    "purge_disk": False,
                    "resource": "vm_workspace",
                    "source": "lifecycle_vm_reap",
                }
            ),
        )
        proposal.update(
            expected_pvc_uid=self.disk,
            predecessor_evidence=vm,
            predecessor_cleanup_admission_id=str(admission),
        )

    async def wants_a_vm(self, user, *, on_the_disk=False):
        """A Job of this person asks for its VM."""
        return await waiter(
            self.db,
            self.store,
            self.inventory,
            user_id=user,
            prepare=self.kept if on_the_disk else None,
        )

    async def scans(self, times=3):
        for _ in range(times):
            await self.db.execute(
                "UPDATE vm_creation_retries SET next_probe_at=clock_timestamp()"
                "-interval '1 second' WHERE state IN ('queued','cancel_requested')"
            )
            await self.service.reconcile_once()

    async def state(self, request):
        return tuple(
            await self.db.fetchrow(
                "SELECT r.state,r.reason,w.state,w.reason FROM vm_creation_retries r "
                "JOIN vm_resource_waiters w USING(request_id) WHERE request_id=$1",
                request["request_id"],
            )
        )


STOPPED = ("attention", "disk_unusable", "parked", "retry_attention")


async def installation_with_quotas(db, monkeypatch, made=None):  # noqa: F811
    store, inventory, observed, *_ = made or await environment(
        db, installation_count=10, owner_count=10
    )
    observed = successor(observed)
    observed["nodes"][0]["allocatable"].update(
        cpu_millicores=10**6, memory_bytes=10**13, ephemeral_storage_bytes=10**13
    )
    monkeypatch.setenv(
        "VM_RESOURCE_ADMISSION_CONFIG", json.dumps(store.policy_document)
    )
    return Installation(db, store, inventory, observed)


@pytest.mark.asyncio
async def test_the_next_vm_of_the_same_person_does_not_wait_for_it(
    db,  # noqa: F811
    monkeypatch,
):
    it = await installation_with_quotas(db, monkeypatch)
    await it.volume_is("Lost")
    person = uuid4()
    lost = await it.wants_a_vm(person, on_the_disk=True)
    newer = await it.wants_a_vm(person)

    await it.scans()

    assert set(it.asked) == {str(newer["job_id"])}
    assert await it.state(lost) == STOPPED
    shown = redact(await db.get_job(str(lost["job_id"])))["vm_creation"]
    assert DISK_UNUSABLE_TEXT in json.dumps(shown)


@pytest.mark.asyncio
@pytest.mark.parametrize("first", ["Lost", "Pending"])
async def test_the_vms_of_others_do_not_wait_for_it(
    db,  # noqa: F811
    monkeypatch,
    first,
):
    """``Pending``: it was passed over so often that its place is protected."""
    it = await installation_with_quotas(db, monkeypatch)
    await it.volume_is(first)
    lost = await it.wants_a_vm(uuid4(), on_the_disk=True)
    others = []
    for _ in range(4):
        others.append(str((await it.wants_a_vm(uuid4()))["job_id"]))
        await it.scans(1)
    if first == "Pending":
        assert len(set(it.asked)) < 4
        await it.volume_is("Lost")

    await it.scans()

    assert set(it.asked) == set(others)
    assert await it.state(lost) == STOPPED
    assert not await db.fetchval(
        "SELECT count(*) FROM vm_resource_reservations WHERE request_id=$1",
        lost["request_id"],
    )


@pytest.mark.asyncio
async def test_a_sleeping_session_on_it_does_not_hold_up_the_others(
    db,  # noqa: F811
    monkeypatch,
):
    """A Session keeps its disk while it sleeps, and is woken."""
    made = await retained_wake_partial(db, monkeypatch, admit=False, budget=10)
    *_, session, wake, disk = made
    it = await installation_with_quotas(db, monkeypatch, made)
    it.disk = disk
    await it.volume_is("Lost")
    owner = await db.fetchval("SELECT user_id FROM threads WHERE id=$1", session)
    of_the_same_person = await it.wants_a_vm(owner)
    of_another = await it.wants_a_vm(uuid4())

    await it.scans()

    others = {str(of_the_same_person["job_id"]), str(of_another["job_id"])}
    assert set(it.asked) == others
    assert await it.state({"request_id": wake}) == STOPPED

    await it.volume_is("Bound")
    async with db.acquire() as conn:
        assert await VMCreationRetryStore.requeue_on_conn(conn, wake)
    await it.scans()

    assert set(it.asked) == others | {str(session)}


@pytest.mark.asyncio
async def test_it_is_not_passed_over_while_it_has_not_been_looked_at(
    db,  # noqa: F811
    monkeypatch,
):
    it = await installation_with_quotas(db, monkeypatch)
    await it.volume_is("Lost")
    person = uuid4()
    lost = await it.wants_a_vm(person, on_the_disk=True)
    newer = await it.wants_a_vm(person)

    admission = await it.store.admit(request_id=str(newer["request_id"]))

    assert admission["action"] == "admitted"
    row = await db.fetchrow(
        "SELECT state,bypasses,protected_order FROM vm_resource_waiters "
        "WHERE request_id=$1",
        lost["request_id"],
    )
    assert tuple(row) == ("waiting", 0, None)


@pytest.mark.asyncio
async def test_it_goes_on_when_the_volume_is_back(db, monkeypatch):  # noqa: F811
    it = await installation_with_quotas(db, monkeypatch)
    await it.volume_is("Lost")
    lost = await it.wants_a_vm(uuid4(), on_the_disk=True)
    await it.scans()
    assert await it.state(lost) == STOPPED

    await it.volume_is("Bound")
    await it.scans()
    # Nobody has resumed it yet.
    assert (await it.state(lost), it.asked) == (STOPPED, [])

    async with db.acquire() as conn:
        assert await VMCreationRetryStore.requeue_on_conn(conn, lost["request_id"])
    await it.scans()

    assert set(it.asked) == {str(lost["job_id"])}
    assert (await it.state(lost))[2:] == ("admitted", None)


@pytest.mark.asyncio
async def test_a_cancel_of_it_finishes(db, monkeypatch):  # noqa: F811
    it = await installation_with_quotas(db, monkeypatch)
    await it.volume_is("Lost")
    lost = await it.wants_a_vm(uuid4(), on_the_disk=True)
    await it.scans()
    assert await it.state(lost) == STOPPED

    async with db.acquire() as conn, conn.transaction():
        await conn.execute(
            "UPDATE jobs SET status='cancelled' WHERE id=$1", lost["job_id"]
        )
    await it.scans()

    state, _, place, _ = await it.state(lost)
    assert (state, place) == ("settled", "cancelled")
    assert it.asked == []
