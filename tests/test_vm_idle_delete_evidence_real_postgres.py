"""What PostgreSQL accepts as the proof that a VM is gone, when a Delete asks.

On real PostgreSQL with the real stores. The sleep, the wake and the clean-ups are
those of the product; the cluster is faked. Who closes the sleep of a Job that ends
is another matter: here that is written directly.
"""
# ruff: noqa: F811 -- imported pytest fixtures and their parameter names

from __future__ import annotations

import json
from types import SimpleNamespace
from uuid import UUID, uuid4

import asyncpg
import pytest

from orchestrator.services.vm_creation_retry_store import VMCreationRetryStore
from orchestrator.services.vm_job_retained_disk_purge import (
    acquire_job_retained_disk_purge,
    complete_job_retained_disk_purge,
)
from orchestrator.services.vm_provisioner import VMTeardownIdentity
from orchestrator.services.vm_resource_waiter_maintenance import (
    VMResourceWaiterMaintenance,
)
from orchestrator.services.vm_workspace_recovery_store import (
    KEEPS_THAT_DELETE_ACCEPTS,
    VMWorkspaceRecoveryStore,
    acquire_vm_cleanup_permit,
    complete_vm_cleanup_permit,
)
from tests import test_vm_job_lifecycle_terminal_real_postgres as lifecycle
from tests import test_vm_job_retained_late_purge_real_postgres as late_purge
from tests import test_vm_never_issued_job_terminal_real_postgres as never_issued
from tests._vm_delete_proofs_before import compared
from tests.test_vm_idle_wake_limit_real_postgres import (
    _base_db,  # noqa: F401
    _db_fixture,  # noqa: F401
    _schema_applied,  # noqa: F401
    db,  # noqa: F401
    pg_dsn,  # noqa: F401
    postgres_db_fixture,  # noqa: F401
    runtime_schema,  # noqa: F401
    waking_job,
    whole_schema,  # noqa: F401
)
from tests.test_vm_resource_job_runtime_real_postgres import charged_idle_wait

PURGES = (
    "job_terminal_vm_release",
    "public_vm_delete",
    "lifecycle_vm_delete",
    "lifecycle_vm_kept_disk",
    "completion_workspace_teardown",
)


async def evidence(db, request_id):
    answer = await db.fetchval("SELECT vm_job_terminal_packet_evidence($1)", request_id)
    return None if answer is None else json.loads(answer)


async def creations(db, owner):
    """The Job's creations, oldest first."""
    return await db.fetch(
        "SELECT * FROM vm_creation_retries WHERE job_id=$1 ORDER BY created_at",
        UUID(str(owner)),
    )


def identity_of(vm, pvc_uid):
    return VMTeardownIdentity(
        provision_generation=vm["generation"],
        vm_uid=vm["vm_uid"],
        rootdisk_pvc_uid=pvc_uid,
    )


async def ends(db, owner, *, status="failed", vm=None):
    """The Job has ended, its sleep is closed and its disk is kept."""
    await db.execute(
        "UPDATE vm_idle_operations SET phase='superseded',closed_at=clock_timestamp() "
        "WHERE owner_id=$1 AND closed_at IS NULL",
        UUID(owner),
    )
    context = json.loads(
        await db.fetchval("SELECT context FROM jobs WHERE id=$1", UUID(owner))
    )
    if context["vm"]["status"] in ("suspended", "deleted"):
        context["vm"].update(status="deleted", rootdisk="kept")
        context["vm"].pop("_suspend_remote_io_closed", None)
    context["_stateless_delete_pending"] = True
    await db.execute("UPDATE run_queue SET state='done' WHERE unit_id=$1", UUID(owner))
    await db.execute(
        "UPDATE jobs SET status=$2,context=$3::jsonb,freeze_data=NULL WHERE id=$1",
        UUID(owner),
        status,
        json.dumps(context),
    )


async def clean_up(db, owner, identity, *, source, purge, provisioner=None):
    """One finished clean-up of the product."""
    store = VMWorkspaceRecoveryStore(db)
    permit = await acquire_vm_cleanup_permit(
        store,
        owner_kind="job",
        owner_id=owner,
        identity=identity,
        source=source,
        purge_disk=purge,
    )
    assert permit.allowed, permit
    await complete_vm_cleanup_permit(
        store, permit, outcome="completed", provisioner=provisioner
    )
    row = await db.fetchrow(
        "SELECT * FROM vm_workspace_cleanup_admissions WHERE id=$1",
        permit.admission_id,
    )
    assert row["outcome"] == "completed"
    return row


def controller_says(job, *, disk):
    """The controller's signed answer that the VM of this Job is gone."""

    async def gone(candidate):
        return {**await job._gone(candidate), "pvc_disposition": disk}

    return SimpleNamespace(attest_vm_cleanup_stop=gone)


async def process_zero(db, owner, generation):
    await db.execute(
        "INSERT INTO managed_repository_process_zero_receipts "
        "(owner_kind,owner_id,scope,provisioner,runtime_incarnation) "
        "VALUES('job',$1,'vm','vm',$2) ON CONFLICT DO NOTHING",
        UUID(owner),
        generation,
    )


async def sleeping_job(db, monkeypatch):
    """Its VM slept once. Nobody has asked for it again."""
    job = await waking_job(db, monkeypatch)
    await db.execute(
        "UPDATE vm_idle_operations SET phase='suspended',wake_id=NULL,"
        "wake_generation=NULL,wake_request_id=NULL,wake_requested=FALSE,"
        "wake_execution_requested=FALSE WHERE id=$1",
        job.id,
    )
    return job


def slept(job):
    return identity_of(job.identity, job.identity["pvc_uid"])


async def falls_asleep_again(db, job):
    """The VM of the wake stops too: the same proof as of the first sleep."""
    vm = job.made[-1]
    operation = uuid4()
    await process_zero(db, job.owner, vm["generation"])
    stop = {
        "version": 1,
        "kind": "vm_idle_physical_stop",
        "operation_id": str(operation),
        "generation": vm["generation"],
        **{key: vm[key] for key in ("vm_uid", "vmi_uid", "launcher_uid")},
        "pvc_uid": job.identity["pvc_uid"],
        "vm_absent": True,
        "vmi_absent": True,
        "launcher_absent": True,
        "retained_pvc": True,
        "controller_authenticated": True,
        "same_generation_replacement": False,
    }
    await db.execute(
        "INSERT INTO vm_idle_operations(id,owner_kind,owner_id,phase,episode_id,"
        "episode_revision,provision_generation,vm_uid,vmi_uid,launcher_uid,pvc_uid,"
        "retained_kind,stop_evidence,stop_verified_at) VALUES($1,'job',$2,'suspended',"
        "gen_random_uuid(),2,$3,$4,$5,$6,$7,'rootdisk',$8::jsonb,clock_timestamp())",
        operation,
        UUID(job.owner),
        *(UUID(vm[k]) for k in ("generation", "vm_uid", "vmi_uid", "launcher_uid")),
        UUID(job.identity["pvc_uid"]),
        json.dumps(stop),
    )
    await db.execute(
        "UPDATE jobs SET context=jsonb_set(context,'{vm}',context->'vm'||$2::jsonb) "
        "WHERE id=$1",
        UUID(job.owner),
        json.dumps(
            {
                "status": "suspended",
                "rootdisk": "kept",
                "_suspend_remote_io_closed": str(operation),
            }
        ),
    )
    async with db.acquire() as conn, conn.transaction():
        await conn.execute(
            "UPDATE vm_resource_reservations SET state='teardown' WHERE id=$1",
            vm["reservation"],
        )
        await conn.execute(
            "UPDATE vm_resource_reservations SET state='released',"
            "released_at=clock_timestamp(),release_evidence=jsonb_build_object("
            "'kind','exact_compute_absent','operation_id',$2::text,'job_id',$3::text,"
            "'provision_generation',$4::text,'vm_uid',$5::text,'vmi_uid',$6::text,"
            "'launcher_uid',$7::text,'pvc_uid',$8::text,'stop_evidence_digest',"
            "(SELECT 'sha256:'||encode(sha256(convert_to(stop_evidence::text,'UTF8')),"
            "'hex') FROM vm_idle_operations WHERE id=$2::text::uuid)) WHERE id=$1",
            vm["reservation"],
            str(operation),
            job.owner,
            *(vm[k] for k in ("generation", "vm_uid", "vmi_uid", "launcher_uid")),
            job.identity["pvc_uid"],
        )
        await conn.execute(
            "UPDATE vm_resource_waiters SET state='released',revision=revision+1 "
            "WHERE provision_generation=$1",
            UUID(vm["generation"]),
        )


# --- Jobs --------------------------------------------------------------------


@pytest.mark.asyncio
@pytest.mark.parametrize("case", ["once", "twice", "slept_then_awake"])
async def test_a_job_that_slept_can_be_deleted(db, monkeypatch, case):
    if case == "once":
        job = await sleeping_job(db, monkeypatch)
        last, provisioner = slept(job), None
    else:
        job = await waking_job(db, monkeypatch)
        await job.wake_up()
        last = identity_of(job.made[-1], job.identity["pvc_uid"])
        provisioner = controller_says(job, disk="purged")
        if case == "twice":
            await falls_asleep_again(db, job)
    await ends(db, job.owner)
    if case == "slept_then_awake":
        await process_zero(db, job.owner, job.made[-1]["generation"])
    rows = await creations(db, job.owner)
    assert len(rows) == (1 if case == "once" else 2)
    assert [await evidence(db, row["request_id"]) for row in rows] == [None] * len(rows)

    purge = await clean_up(
        db,
        job.owner,
        last,
        source="job_terminal_vm_release",
        purge=True,
        provisioner=provisioner,
    )

    for row in rows:
        proof = await evidence(db, row["request_id"])
        assert proof is not None, row["provision_generation"]
        assert proof["kind"] == "physical_stop"
        assert proof["cleanup_admission_id"] == str(purge["id"])
        assert proof["vm_uid"] == str(row["observed_vm_uid"])
        assert proof["pvc_uid"] == job.identity["pvc_uid"]
        # The row of the audit is compared with a second answer.
        assert await evidence(db, row["request_id"]) == proof
    first = await evidence(db, rows[0]["request_id"])
    assert first["stop"]["kind"] == "idle_operation"
    assert first["stop"]["operation_id"] == str(job.id)


@pytest.mark.asyncio
async def test_a_given_back_generation_counts(db, monkeypatch):
    """The VM of the wake never got ready, and the wake gave it back."""
    job = await waking_job(db, monkeypatch)
    await job.make_vm(seconds_ago=901)
    assert await job.tick() == 1
    assert [generation for generation, _ in job.deletes] == [job.made[0]["generation"]]
    await ends(db, job.owner)
    first, second = await creations(db, job.owner)

    purge = await clean_up(
        db, job.owner, slept(job), source="job_terminal_vm_release", purge=True
    )

    assert (await evidence(db, first["request_id"]))["stop"]["kind"] == "idle_operation"
    proof = await evidence(db, second["request_id"])
    assert proof["kind"] == "physical_stop"
    assert proof["cleanup_admission_id"] == str(purge["id"])
    assert proof["stop"]["source"] == "dispatcher_vm_recycle"
    assert proof["vm_uid"] == job.made[0]["vm_uid"]


async def gives_the_wake_up(db, job, source):
    """What the background does with the creation of a Job that has ended."""
    request_id = str(source["request_id"])
    await db.execute("SELECT request_vm_creation_retry_cancel($1)", UUID(job.owner))
    waiter = await VMResourceWaiterMaintenance(job.policy).maintain(
        request_id=request_id
    )
    assert waiter["action"] == "cancelled"
    settled = await VMCreationRetryStore(db).settle_never_issued(request_id=request_id)
    assert settled == {"settled": True, "disposition": "never_issued"}


async def sleeps_again(db, job):
    async with db.acquire() as conn, conn.transaction():
        return await job.service.store.return_to_sleep_on_conn(
            conn, await job.operation(), try_again=False, reason=None
        )


async def withdrawn(db, monkeypatch):
    """The Job ended while its wake waited for a machine: no VM was made."""
    job = await waking_job(db, monkeypatch)
    source = await job.ask_for_vm()
    context = await job.context()
    assert context["vm"]["provision_generation"] == str(source["provision_generation"])
    await db.execute("UPDATE jobs SET status='failed' WHERE id=$1", UUID(job.owner))
    await gives_the_wake_up(db, job, source)
    assert await sleeps_again(db, job)
    await ends(db, job.owner)
    return job, source["request_id"]


@pytest.mark.asyncio
@pytest.mark.parametrize("asked", [True, False], ids=["waits", "not_asked_yet"])
async def test_only_an_ended_job_drops_a_wake_that_made_no_vm(db, monkeypatch, asked):
    """Its record names the sleeping VM again. Nothing else says that no VM of the
    wake can run."""
    job = await waking_job(db, monkeypatch)
    source = await job.ask_for_vm() if asked else None
    if not asked:
        assert await job.tick() == 1
    wake = (await job.operation())["wake_generation"]
    assert (await job.context())["vm"]["provision_generation"] == str(wake)

    async def made_no_vm():
        return await db.fetchval(
            "SELECT job_vm_creation_never_issued_terminal_source($1,$2)",
            UUID(job.owner),
            str(wake),
        )

    assert not await made_no_vm()
    if asked:
        # The creation can still go on.
        assert not await sleeps_again(db, job)
    else:
        with pytest.raises(asyncpg.CheckViolationError, match="process-zero"):
            await sleeps_again(db, job)

    await db.execute("UPDATE jobs SET status='cancelled' WHERE id=$1", UUID(job.owner))
    if asked:
        assert not await made_no_vm()
        assert not await sleeps_again(db, job)
        await gives_the_wake_up(db, job, source)
    assert await made_no_vm()
    assert await sleeps_again(db, job)

    vm = (await job.context())["vm"]
    assert (vm["status"], vm["vm_uid"]) == ("suspended", job.identity["vm_uid"])


@pytest.mark.asyncio
async def test_a_wake_that_made_a_vm_is_not_dropped(db, monkeypatch):
    job = await waking_job(db, monkeypatch)
    vm = await job.make_vm()
    await db.execute("UPDATE jobs SET status='cancelled' WHERE id=$1", UUID(job.owner))
    assert not await db.fetchval(
        "SELECT job_vm_creation_never_issued_terminal_source($1,$2)",
        UUID(job.owner),
        vm["generation"],
    )


@pytest.mark.asyncio
async def test_a_withdrawn_wake_counts(db, monkeypatch):
    job, request_id = await withdrawn(db, monkeypatch)
    assert await evidence(db, request_id) is None

    purge = await clean_up(
        db, job.owner, slept(job), source="job_terminal_vm_release", purge=True
    )

    proof = await evidence(db, request_id)
    assert proof["kind"] == "never_issued"
    assert proof["cleanup_admission_id"] == str(purge["id"])
    assert (proof["vm_uid"], proof["stop"]) == (None, None)
    first = (await creations(db, job.owner))[0]
    assert (await evidence(db, first["request_id"]))["kind"] == "physical_stop"


@pytest.mark.asyncio
async def test_no_purge_no_evidence(db, monkeypatch):
    """Its disk is still there, or only kept once more."""
    job, request_id = await withdrawn(db, monkeypatch)
    first = (await creations(db, job.owner))[0]["request_id"]
    await clean_up(db, job.owner, slept(job), source="lifecycle_vm_delete", purge=False)
    assert await evidence(db, first) is None
    assert await evidence(db, request_id) is None


@pytest.mark.asyncio
@pytest.mark.parametrize("foreign", ["disk", "job", "vm", "keep", "open", "earlier"])
async def test_a_foreign_purge_does_not_count(db, monkeypatch, foreign):
    job = await sleeping_job(db, monkeypatch)
    await ends(db, job.owner)
    [row] = await creations(db, job.owner)
    owner, pvc, vm = job.owner, job.identity["pvc_uid"], job.identity["vm_uid"]
    if foreign == "job":
        owner = str(
            await db.fetchval(
                "INSERT INTO jobs(description,status) VALUES('other','failed') "
                "RETURNING id"
            )
        )
    # Written as it would stand there: the store admits no such clean-up.
    purge = await db.fetchval(
        "INSERT INTO vm_workspace_cleanup_admissions(id,owner_kind,owner_id,pvc_uid,"
        "source,request_id,intent_digest,admitted_at,completed_at,outcome) "
        "SELECT gen_random_uuid(),'job',$1::uuid,$2::uuid,'job_terminal_vm_release',"
        "gen_random_uuid(),vm_job_cleanup_intent_digest($1::uuid,$3::uuid,$4::uuid,"
        "$2::uuid,'job_terminal_vm_release',$5),"
        "clock_timestamp()-interval '3 hours',"
        "CASE $6 WHEN 'open' THEN NULL WHEN 'earlier' "
        "THEN clock_timestamp()-interval '2 hours' ELSE clock_timestamp() END,"
        "CASE $6 WHEN 'open' THEN NULL ELSE 'completed' END RETURNING id",
        UUID(owner),
        uuid4() if foreign == "disk" else UUID(pvc),
        row["provision_generation"],
        uuid4() if foreign == "vm" else UUID(vm),
        foreign != "keep",
        foreign,
    )
    assert purge is not None

    assert await evidence(db, row["request_id"]) is None


@pytest.mark.asyncio
async def test_an_open_operation_does_not_count(db, monkeypatch):
    job = await sleeping_job(db, monkeypatch)
    await ends(db, job.owner)
    [row] = await creations(db, job.owner)
    await clean_up(
        db, job.owner, slept(job), source="job_terminal_vm_release", purge=True
    )
    assert await evidence(db, row["request_id"]) is not None

    await db.execute(
        "UPDATE vm_idle_operations SET phase='suspended',closed_at=NULL WHERE id=$1",
        job.id,
    )
    assert await evidence(db, row["request_id"]) is None


async def awake_job(db, monkeypatch, *, stopped=True, **told):
    """A charged Job of the shared pool whose first VM runs. It has ended."""
    policy, retry, _admitted, _episode, identity = await charged_idle_wait(
        db, monkeypatch
    )
    monkeypatch.setenv(
        "VM_RESOURCE_ADMISSION_CONFIG", json.dumps(policy.policy_document)
    )
    owner = str(retry["job_id"])
    await ends(db, owner)
    if stopped:
        await process_zero(db, owner, identity["generation"])

    def controller(disk):
        async def gone(_candidate):
            return {
                "version": 1,
                "kind": "vm_cleanup_physical_stop",
                "job_id": owner,
                "provision_generation": identity["generation"],
                **{k: identity[k] for k in ("vm_uid", "vmi_uid", "launcher_uid")},
                "pvc_uid": identity["pvc_uid"],
                "vm_absent": True,
                "vmi_absent": True,
                "launcher_absent": True,
                "same_generation_replacement": False,
                "pvc_disposition": disk,
                "controller_authenticated": True,
                **told,
            }

        return SimpleNamespace(attest_vm_cleanup_stop=gone)

    return owner, retry["request_id"], identity, controller


async def recorded(db, owner, **vm):
    await db.execute(
        "UPDATE jobs SET context=jsonb_set(context,'{vm}',context->'vm'||$2::jsonb) "
        "WHERE id=$1",
        UUID(owner),
        json.dumps(vm),
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("kept_by", KEEPS_THAT_DELETE_ACCEPTS)
async def test_whoever_kept_the_disk_its_purge_is_the_proof(db, monkeypatch, kept_by):
    owner, request_id, identity, controller = await awake_job(db, monkeypatch)
    vm = identity_of(identity, identity["pvc_uid"])
    await clean_up(
        db, owner, vm, source=kept_by, purge=False, provisioner=controller("retained")
    )
    assert await evidence(db, request_id) is None

    # Not the typed purge: that one brings its own proof.
    source = "lifecycle_vm_kept_disk"
    purge = await clean_up(db, owner, vm, source=source, purge=True)

    proof = await evidence(db, request_id)
    assert proof["kind"] == "physical_stop"
    assert proof["cleanup_admission_id"] == str(purge["id"])
    assert proof["stop"]["source"] == kept_by


@pytest.mark.asyncio
@pytest.mark.parametrize("purged_by", PURGES)
async def test_whoever_purged_the_disk_with_its_vm_counts(db, monkeypatch, purged_by):
    """``completion_workspace_teardown`` is the clean-up of a completed Job."""
    owner, request_id, identity, controller = await awake_job(db, monkeypatch)
    purge = await clean_up(
        db,
        owner,
        identity_of(identity, identity["pvc_uid"]),
        source=purged_by,
        purge=True,
        provisioner=controller("purged"),
    )
    proof = await evidence(db, request_id)
    assert proof["kind"] == "physical_stop"
    assert proof["cleanup_admission_id"] == str(purge["id"])


@pytest.mark.asyncio
async def test_a_second_finished_purge_of_the_same_vm_does_not_hold(db, monkeypatch):
    """The reaper finished its own while the Delete was admitting another."""
    owner, request_id, identity, controller = await awake_job(db, monkeypatch)
    vm = identity_of(identity, identity["pvc_uid"])
    first = await clean_up(
        db,
        owner,
        vm,
        source="lifecycle_vm_delete",
        purge=True,
        provisioner=controller("purged"),
    )
    before = await evidence(db, request_id)
    await clean_up(db, owner, vm, source="job_terminal_vm_release", purge=True)

    proof = await evidence(db, request_id)
    assert before is not None and proof is not None
    assert proof["cleanup_admission_id"] == str(first["id"])


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "kept_by", [k for k in KEEPS_THAT_DELETE_ACCEPTS if k != "public_vm_delete"]
)
async def test_the_typed_purge_accepts_every_keep(db, monkeypatch, kept_by):
    owner, request_id, identity, controller = await awake_job(db, monkeypatch)
    vm = identity_of(identity, identity["pvc_uid"])
    await clean_up(
        db, owner, vm, source=kept_by, purge=False, provisioner=controller("retained")
    )
    await recorded(db, owner, status="deleted", rootdisk="kept")

    await typed_purge(db, owner, vm, controller("purged"))

    assert (await evidence(db, request_id))["kind"] == "retained_late_purge"


async def typed_purge(db, owner, vm, provisioner):
    store = VMWorkspaceRecoveryStore(db)
    permit = await acquire_job_retained_disk_purge(store, job_id=owner, identity=vm)
    assert permit is not None and permit.allowed, permit
    scope = await db.fetchrow(
        "SELECT controller_configuration->>'namespace' AS namespace,"
        "controller_configuration->'resource_admission'->>'cluster_id' AS cluster_id "
        "FROM vm_creation_retries WHERE provision_generation=$1",
        UUID(vm.provision_generation),
    )
    gone = provisioner.attest_vm_cleanup_stop

    async def signed(candidate):
        return {
            **await gone(candidate),
            "controller_scope": {"version": 1, **dict(scope)},
        }

    await complete_job_retained_disk_purge(
        store,
        permit,
        outcome="completed",
        provisioner=SimpleNamespace(attest_vm_cleanup_stop=signed),
    )
    return permit


@pytest.mark.asyncio
async def test_the_typed_purge_knows_the_sleep_before_the_keep(db, monkeypatch):
    """It slept, woke, and the dispatcher gave the VM of the wake back. The sleep
    left no receipt of its stop, and the purge asks about every VM of the disk."""
    job = await waking_job(db, monkeypatch)
    await job.wake_up()
    await ends(db, job.owner)
    vm = identity_of(job.made[-1], job.identity["pvc_uid"])
    await process_zero(db, job.owner, vm.provision_generation)
    await clean_up(
        db,
        job.owner,
        vm,
        source="dispatcher_vm_recycle",
        purge=False,
        provisioner=controller_says(job, disk="retained"),
    )
    await recorded(db, job.owner, status="deleted", rootdisk="kept")

    await typed_purge(db, job.owner, vm, controller_says(job, disk="purged"))

    kinds = [
        (await evidence(db, row["request_id"]))["kind"]
        for row in await creations(db, job.owner)
    ]
    assert kinds == ["physical_stop", "retained_late_purge"]


@pytest.mark.asyncio
async def test_a_vm_that_never_got_a_machine_gives_its_charge_back(db, monkeypatch):
    """Quotas are on and no launcher ever ran, so none was ever bound."""
    job = await waking_job(db, monkeypatch)
    vm = await job.make_vm(bound=False)
    pvc = job.identity["pvc_uid"]
    await ends(db, job.owner)
    row = (await creations(db, job.owner))[-1]
    admission = uuid4()
    stop = {
        "version": 1,
        "kind": "vm_cleanup_physical_stop",
        "job_id": job.owner,
        "provision_generation": vm["generation"],
        "vm_uid": vm["vm_uid"],
        "vmi_uid": None,
        "launcher_uid": None,
        "pvc_uid": pvc,
        "vm_absent": True,
        "vmi_absent": True,
        "launcher_absent": True,
        "same_generation_replacement": False,
        "controller_authenticated": True,
        "pvc_disposition": "retained",
    }
    proof = {
        "kind": "exact_cleanup_unbound_absent",
        "cleanup_admission_id": str(admission),
        "stop_evidence": stop,
    }

    async def release(proof):
        async with db.acquire() as conn, conn.transaction():
            await conn.execute(
                "UPDATE vm_resource_reservations SET state='released',"
                "released_at=clock_timestamp(),release_evidence=$2::jsonb WHERE id=$1",
                vm["reservation"],
                json.dumps(proof),
            )

    async def refused(proof):
        with pytest.raises(asyncpg.CheckViolationError):
            await release(proof)

    async def binds():
        with pytest.raises(asyncpg.CheckViolationError):
            await job.bind(vm)

    await db.execute(
        "INSERT INTO vm_workspace_cleanup_admissions(id,owner_kind,owner_id,pvc_uid,"
        "source,request_id,intent_digest) SELECT $1,'job',$2,$3,"
        "'dispatcher_vm_recycle',gen_random_uuid(),vm_job_cleanup_intent_digest("
        "$2,$4,$5,$3,'dispatcher_vm_recycle',FALSE)",
        admission,
        UUID(job.owner),
        UUID(pvc),
        UUID(vm["generation"]),
        UUID(vm["vm_uid"]),
    )
    await process_zero(db, job.owner, vm["generation"])
    # First nobody may bind a launcher any more, then the controller is asked.
    await refused(proof)
    await db.execute(
        "UPDATE vm_resource_reservations SET state='teardown' WHERE id=$1",
        vm["reservation"],
    )
    await binds()
    await refused(proof)  # The clean-up is open.
    await db.execute(
        "UPDATE vm_workspace_cleanup_admissions SET completed_at=clock_timestamp(),"
        "outcome='completed' WHERE id=$1",
        admission,
    )
    for key, value in {
        "vm_absent": False,
        "launcher_absent": False,
        "launcher_uid": vm["launcher_uid"],
        "vm_uid": str(uuid4()),
        "provision_generation": job.identity["generation"],
        "pvc_disposition": "purged",
        "controller_authenticated": False,
    }.items():
        await refused({**proof, "stop_evidence": {**stop, key: value}})
    await refused({**proof, "cleanup_admission_id": str(uuid4())})

    await release(proof)

    await binds()
    await db.execute(
        "UPDATE vm_resource_waiters SET state='released',revision=revision+1 "
        "WHERE request_id=$1",
        row["request_id"],
    )
    await clean_up(
        db, job.owner, slept(job), source="job_terminal_vm_release", purge=True
    )
    packet = await evidence(db, row["request_id"])
    assert packet["kind"] == "physical_stop"
    assert packet["stop"]["kind"] == "never_had_a_machine"


@pytest.mark.asyncio
async def test_a_vm_that_had_a_machine_needs_the_receipt_of_its_stop(db, monkeypatch):
    job = await waking_job(db, monkeypatch)
    vm = await job.make_vm()
    await ends(db, job.owner)
    await db.execute(
        "UPDATE vm_resource_reservations SET state='teardown' WHERE id=$1",
        vm["reservation"],
    )
    with pytest.raises(asyncpg.CheckViolationError):
        await db.execute(
            "UPDATE vm_resource_reservations SET state='released',"
            "released_at=clock_timestamp(),release_evidence="
            '\'{"kind":"exact_cleanup_unbound_absent"}\'::jsonb WHERE id=$1',
            vm["reservation"],
        )


@pytest.mark.asyncio
@pytest.mark.parametrize("stopped_by", ["sleep", "clean_up", "nobody"])
async def test_a_vm_that_was_recorded_while_quotas_were_off(
    db, monkeypatch, stopped_by
):
    """It has no charge. That is no proof, and the stop still is one."""
    job = await sleeping_job(db, monkeypatch)
    await ends(db, job.owner)
    [row] = await creations(db, job.owner)
    async with db.acquire() as conn, conn.transaction():
        await conn.execute("SET LOCAL session_replication_role=replica")
        for table in ("vm_resource_reservations", "vm_resource_waiters"):
            await conn.execute(
                f"DELETE FROM {table} WHERE request_id=$1", row["request_id"]
            )
        await conn.execute(
            "UPDATE vm_creation_retries SET controller_configuration="
            "(controller_configuration-'resource_admission')||'{\"version\":1}'::jsonb "
            "WHERE request_id=$1",
            row["request_id"],
        )
        if stopped_by != "sleep":
            await conn.execute("DELETE FROM vm_idle_operations WHERE id=$1", job.id)
    if stopped_by == "clean_up":
        await clean_up(
            db, job.owner, slept(job), source="dispatcher_vm_recycle", purge=False
        )
    await clean_up(
        db, job.owner, slept(job), source="job_terminal_vm_release", purge=True
    )
    proof = await evidence(db, row["request_id"])
    assert (proof is None) is (stopped_by == "nobody")


@pytest.mark.asyncio
@pytest.mark.parametrize("deleted", [False, True], ids=["cancel", "delete"])
async def test_only_a_cancel_needs_its_own_keep_of_a_running_vm(
    db, monkeypatch, deleted
):
    """A Cancel keeps the disk under an authority of its own. A Delete that follows
    before the VM has stopped takes the disk, and has none."""
    owner, request_id, identity, _controller = await awake_job(
        db, monkeypatch, stopped=False
    )
    await db.execute(
        "UPDATE vm_creation_retries SET boot_counted=TRUE,ready_at=clock_timestamp() "
        "WHERE request_id=$1",
        request_id,
    )
    await db.execute(
        "UPDATE jobs SET status='cancelled',context=(context"
        "-'_stateless_delete_pending')||jsonb_build_object("
        "'_stateless_cancel_cleanup_pending',TRUE)||CASE WHEN $2::boolean "
        "THEN '{\"_stateless_delete_pending\":true}' ELSE '{}' END::jsonb WHERE id=$1",
        UUID(owner),
        deleted,
    )
    admits = db.execute(
        "INSERT INTO vm_workspace_cleanup_admissions(id,owner_kind,owner_id,pvc_uid,"
        "source,request_id,intent_digest) VALUES(gen_random_uuid(),'job',$1,$2,"
        "'job_terminal_vm_release',gen_random_uuid(),'sha256:x')",
        UUID(owner),
        UUID(identity["pvc_uid"]),
    )
    if deleted:
        assert await admits == "INSERT 0 1"
    else:
        with pytest.raises(asyncpg.CheckViolationError, match="bootstrap"):
            await admits


@pytest.mark.asyncio
async def test_the_lists_are_those_of_postgres(db):
    """Who widens a function widens the list. Otherwise such a disk stays."""
    assert await db.fetchval("SELECT vm_job_disk_keep_sources()") == list(
        KEEPS_THAT_DELETE_ACCEPTS
    )
    assert await db.fetchval("SELECT vm_job_disk_purge_sources()") == list(PURGES)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "scenario",
    ["retained_late_purge", "two_retained", "never_issued", "physical_stop"],
)
async def test_old_answers_are_unchanged(db, monkeypatch, scenario):
    """The Deletes that worked before, each with the test that shows it."""
    run = {
        "retained_late_purge": lambda: (
            late_purge.test_unbound_retained_stop_requires_separate_purge_before_job_delete(
                db, "positive"
            )
        ),
        "two_retained": lambda: (
            late_purge.test_two_retained_generations_share_one_final_purge_after_workspace_release(
                db, False
            )
        ),
        "never_issued": lambda: (
            never_issued.test_final_delete_retains_never_issued_vm_source_and_terminal_receipt(
                db, monkeypatch
            )
        ),
        "physical_stop": lambda: (
            lifecycle.test_completed_lifecycle_vm_delete_yields_exact_physical_terminal_packet(
                db, monkeypatch
            )
        ),
    }[scenario]
    async with compared(db) as answers:
        await run()
        assert await answers() > 0
