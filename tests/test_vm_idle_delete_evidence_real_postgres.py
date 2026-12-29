"""What PostgreSQL accepts as the proof that a VM is gone, when a Delete asks.

On real PostgreSQL with the real stores. The sleep, the wake and the clean-ups are
those of the product; the cluster is faked. Who closes the sleep of a Job that ends
is another matter: here that is written directly.
"""
# ruff: noqa: F811 -- imported pytest fixtures and their parameter names

from __future__ import annotations

import json
from types import SimpleNamespace
from uuid import UUID, uuid4, uuid5

import asyncpg
import pytest

from orchestrator.services.vm_creation_preflight import VMCreationPreflightStore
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
    bind_vm_cleanup_permit,
    cleanup_intent_digest,
    complete_vm_cleanup_permit,
    prepare_vm_cleanup_resource,
    vm_cleanup_request_identity,
)
from tests import test_vm_creation_preflight_real_postgres as preflight
from tests import test_vm_creation_retry_real_postgres as creation
from tests import test_vm_job_lifecycle_terminal_real_postgres as lifecycle
from tests import test_vm_job_retained_late_purge_real_postgres as late_purge
from tests import test_vm_never_issued_job_terminal_real_postgres as never_issued
from tests import test_vm_resource_whole_store_real_postgres as whole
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
    if source == "completion_workspace_teardown":
        permit = await permit_of_the_completion(store, owner, identity, purge)
    else:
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


async def permit_of_the_completion(store, owner, identity, purge):
    """The end of a completed Job signs its clean-ups itself, with other words
    (``_admit_destructive_cleanup`` in completion_effects)."""
    intent = {
        "provision_generation": identity.provision_generation,
        "purge_disk": purge,
        "vm_uid": identity.vm_uid,
        "owner_kind": "job",
        "owner_id": owner,
        "pvc_uid": identity.rootdisk_pvc_uid,
        "resource": "vm",
        "source": "completion_workspace_teardown",
    }
    request_id = uuid5(uuid4(), f"vm:{identity.rootdisk_pvc_uid}")
    permit = await store.acquire_cleanup_permit(
        owner_kind="job",
        owner_id=UUID(owner),
        pvc_uid=UUID(identity.rootdisk_pvc_uid),
        request_id=request_id,
        source="completion_workspace_teardown",
        intent_digest=cleanup_intent_digest(intent),
    )
    permit = bind_vm_cleanup_permit(permit, request_id=request_id, intent=intent)
    await prepare_vm_cleanup_resource(store, permit)
    return permit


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


async def a_person_purges_the_slept_disk(db, monkeypatch):
    """The VM of the wake was given back with a receipt, and the Job ended on the disk
    of the VM that slept. A person's purge of that disk is sent and not settled."""
    job = await waking_job(db, monkeypatch)
    await job.make_vm(seconds_ago=901)
    assert await job.tick() == 1
    await ends(db, job.owner)
    permit = await acquire_vm_cleanup_permit(
        VMWorkspaceRecoveryStore(db),
        owner_kind="job",
        owner_id=job.owner,
        identity=slept(job),
        source="public_vm_delete",
        purge_disk=True,
    )
    assert permit.allowed, permit
    return job, permit


@pytest.mark.asyncio
async def test_a_person_purges_the_disk_that_a_given_back_vm_left(db, monkeypatch):
    """The process dies after the send, and a second Delete finishes it."""
    job, permit = await a_person_purges_the_slept_disk(db, monkeypatch)
    rows = await creations(db, job.owner)
    assert [await evidence(db, row["request_id"]) for row in rows] == [None, None]

    # The same purge again, not a second one.
    purge = await clean_up(
        db, job.owner, slept(job), source="public_vm_delete", purge=True
    )

    assert purge["id"] == permit.admission_id
    for row in rows:
        proof = await evidence(db, row["request_id"])
        assert proof["cleanup_admission_id"] == str(purge["id"])
    assert await db.delete_job(job.owner, prepared_stateless=True)
    assert await db.get_job(job.owner) is None


#: What makes that purge one of another VM or disk, or of a disk that is still used.
#: ``$1``: the Job, ``$2``: the creation of the VM that slept, ``$3``: that of its wake.
NOT_THE_SLEPT_DISK = {
    "another_vm": "UPDATE vm_workspace_cleanup_admissions c SET intent_digest="
    "vm_job_cleanup_intent_digest($1,r.provision_generation,r.observed_vm_uid,"
    "c.pvc_uid,c.source,TRUE) FROM vm_creation_retries r WHERE r.request_id=$3 "
    "AND c.owner_id=$1 AND c.completed_at IS NULL AND $2::uuid IS NOT NULL",
    "another_disk": "UPDATE vm_creation_retries SET observed_pvc_uid=gen_random_uuid() "
    "WHERE request_id=$2 AND $1::uuid<>$3::uuid",
    "no_proven_stop": "UPDATE vm_idle_operations SET stop_evidence=NULL,"
    "stop_verified_at=NULL WHERE owner_id=$1 AND $2::uuid<>$3::uuid",
    "a_sleep_that_is_open": "UPDATE vm_idle_operations SET phase='waking',"
    "closed_at=NULL WHERE owner_id=$1 AND $2::uuid<>$3::uuid",
    "a_next_vm_that_runs": "UPDATE vm_creation_retries SET observed_vm_uid="
    "gen_random_uuid() WHERE request_id=$3 AND $1::uuid<>$2::uuid",
    "a_next_vm_that_waits": "UPDATE vm_creation_retries SET state='queued',"
    "resolved_at=NULL,observed_vm_uid=NULL WHERE request_id=$3 "
    "AND $1::uuid<>$2::uuid",
    "a_next_vm_that_is_asked_for": "UPDATE jobs SET context=jsonb_set(context,"
    "'{vm,provision_generation}',to_jsonb(gen_random_uuid()::text)) WHERE id=$1 "
    "AND $2::uuid<>$3::uuid",
}


@pytest.mark.asyncio
@pytest.mark.parametrize("wrong", NOT_THE_SLEPT_DISK)
async def test_a_purge_needs_the_typed_proof_unless_all_of_it_slept(
    db, monkeypatch, wrong
):
    job, permit = await a_person_purges_the_slept_disk(db, monkeypatch)
    rows = [row["request_id"] for row in await creations(db, job.owner)]

    async def settles(damage=None):
        async with db.acquire() as conn, conn.transaction():
            if damage:
                await conn.execute("SET LOCAL session_replication_role=replica")
                changed = await conn.execute(damage, UUID(job.owner), *rows)
                assert changed == "UPDATE 1", changed
                await conn.execute("SET LOCAL session_replication_role=origin")
            await conn.execute(
                "UPDATE vm_workspace_cleanup_admissions "
                "SET completed_at=clock_timestamp(),outcome='completed' WHERE id=$1",
                permit.admission_id,
            )

    with pytest.raises(asyncpg.CheckViolationError, match="retained disk purge"):
        await settles(NOT_THE_SLEPT_DISK[wrong])
    # Rolled back, so nothing but the damage was in the way.
    await settles()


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
async def test_a_wake_of_a_failed_job_that_still_asks_may_make_a_vm(db, monkeypatch):
    """Its settings are still asked for, and only a cancelled or completed Job gets no
    creation from that any more."""
    job = await waking_job(db, monkeypatch)
    assert await job.tick() == 1
    owner = UUID(job.owner)
    wake = str((await job.operation())["wake_generation"])
    preflight_of_it = (await job.context())["vm"]["creation_preflight"]
    assert preflight_of_it["state"] == "queued"
    await db.execute("UPDATE jobs SET status='failed' WHERE id=$1", owner)

    assert not await made_no_vm(db, owner, wake)
    with pytest.raises(asyncpg.CheckViolationError, match="process-zero"):
        await sleeps_again(db, job)

    await db.execute(
        "UPDATE jobs SET context=context||'{\"_stateless_delete_pending\":true}' "
        "WHERE id=$1",
        owner,
    )
    assert not await made_no_vm(db, owner, wake)
    assert await VMCreationPreflightStore(db).settle_cancelled(limit=10) == 1
    assert await made_no_vm(db, owner, wake)
    assert await sleeps_again(db, job)


@pytest.mark.asyncio
@pytest.mark.parametrize("case", ["withdrawn", "waits", "resumed", "another_disk"])
async def test_an_ended_job_drops_its_next_vm_that_was_never_made(
    db, monkeypatch, case
):
    """It was resumed on its kept disk and waited for room: no wake says so."""
    job = await waking_job(db, monkeypatch)
    source = await job.ask_for_vm()
    generation = str(source["provision_generation"])
    async with db.acquire() as conn, conn.transaction():
        await conn.execute("SET LOCAL session_replication_role=replica")
        await conn.execute(
            "UPDATE vm_idle_operations SET phase='superseded',"
            "closed_at=clock_timestamp(),wake_id=NULL,wake_generation=NULL,"
            "wake_request_id=NULL,wake_requested=FALSE,"
            "wake_execution_requested=FALSE WHERE id=$1",
            job.id,
        )
    owner = UUID(job.owner)
    await db.execute("UPDATE jobs SET status='cancelled' WHERE id=$1", owner)
    if case != "waits":
        await gives_the_wake_up(db, job, source)
    if case == "resumed":
        await db.execute("UPDATE jobs SET status='paused' WHERE id=$1", owner)
    if case == "another_disk":
        async with db.acquire() as conn, conn.transaction():
            await conn.execute("SET LOCAL session_replication_role=replica")
            await conn.execute(
                "UPDATE vm_creation_retries SET expected_pvc_uid=gen_random_uuid() "
                "WHERE request_id=$1",
                source["request_id"],
            )

    dropped = db.execute(
        "UPDATE jobs SET context=jsonb_set(context,'{vm}',context->'last_vm') "
        "WHERE id=$1 AND context->'vm'->>'provision_generation'=$2",
        owner,
        generation,
    )
    if case == "withdrawn":
        assert await dropped == "UPDATE 1"
        assert (await job.context())["vm"]["vm_uid"] == job.identity["vm_uid"]
        return
    with pytest.raises(asyncpg.CheckViolationError, match="process-zero"):
        await dropped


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


async def is_a_childs_bundle(conn, owner):
    """A Job that works for another one: its bundles do not name its VM."""
    parent = await conn.fetchval(
        "INSERT INTO jobs(description,status) VALUES('its job','failed') RETURNING id"
    )
    await conn.execute(
        "UPDATE jobs SET parent_job_id=$2 WHERE id=$1", UUID(str(owner)), parent
    )
    await conn.execute(A_BUNDLE, UUID(str(owner)))


@pytest.mark.asyncio
@pytest.mark.parametrize("source", ["job_terminal_vm_release", "public_vm_delete"])
async def test_a_withdrawn_wake_of_a_critic_that_worked_counts(db, monkeypatch, source):
    """The VM that slept had been made before its bundle: that is where it worked."""
    job, request_id = await withdrawn(db, monkeypatch)
    async with db.acquire() as conn, conn.transaction():
        await conn.execute("SET LOCAL session_replication_role=replica")
        await is_a_childs_bundle(conn, job.owner)

    await clean_up(db, job.owner, slept(job), source=source, purge=True)

    assert (await evidence(db, request_id))["kind"] == "never_issued"
    assert await db.delete_job(job.owner, prepared_stateless=True)
    assert await db.get_job(job.owner) is None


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
@pytest.mark.parametrize(
    "wrong", [None, "disk", "job", "vm", "ordered", "completed", "open", "earlier"]
)
async def test_a_kept_disk_that_is_missing_needs_no_purge(db, monkeypatch, wrong):
    """The controller did not find it. The row says that, and no purge that never was."""
    job = await sleeping_job(db, monkeypatch)
    await ends(db, job.owner)
    [row] = await creations(db, job.owner)
    owner, pvc, vm = job.owner, job.identity["pvc_uid"], job.identity["vm_uid"]
    if wrong == "job":
        owner = str(
            await db.fetchval(
                "INSERT INTO jobs(description,status) VALUES('other','failed') "
                "RETURNING id"
            )
        )
    missing = await db.fetchval(
        "INSERT INTO vm_workspace_cleanup_admissions(id,owner_kind,owner_id,pvc_uid,"
        "source,request_id,intent_digest,admitted_at,completed_at,outcome) "
        "SELECT gen_random_uuid(),'job',$1::uuid,$2::uuid,'job_kept_disk_missing',"
        "gen_random_uuid(),vm_job_cleanup_intent_digest($1::uuid,$3::uuid,$4::uuid,"
        "$2::uuid,'job_kept_disk_missing',$5),"
        "clock_timestamp()-interval '3 hours',"
        "CASE $6 WHEN 'open' THEN NULL WHEN 'earlier' "
        "THEN clock_timestamp()-interval '2 hours' ELSE clock_timestamp() END,"
        "CASE $6 WHEN 'open' THEN NULL WHEN 'completed' THEN 'completed' "
        "ELSE 'missing' END RETURNING id",
        UUID(owner),
        uuid4() if wrong == "disk" else UUID(pvc),
        row["provision_generation"],
        uuid4() if wrong == "vm" else UUID(vm),
        wrong == "ordered",
        wrong or "",
    )

    proof = await evidence(db, row["request_id"])

    # It is no stop, and nobody may take it for a purge.
    stop = await db.fetchval(
        "SELECT vm_job_creation_stop_evidence($1)->>'disk'", row["request_id"]
    )
    assert stop == "retained"
    if wrong:
        assert proof is None
        return
    assert proof["kind"] == "physical_stop"
    assert proof["cleanup_source"] == "job_kept_disk_missing"
    assert proof["cleanup_admission_id"] == str(missing)
    assert await db.delete_job(job.owner, prepared_stateless=True)
    assert await db.get_job(job.owner) is None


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
@pytest.mark.parametrize("next_vm", ["never_made", "on_another_disk", "waits"])
async def test_the_typed_purge_knows_the_next_vm_that_was_never_made(
    db, monkeypatch, next_vm
):
    """The Job was resumed on its kept disk, and ended while it waited for room."""
    owner, request_id, identity, controller = await awake_job(db, monkeypatch)
    vm = identity_of(identity, identity["pvc_uid"])
    keep = {"purge": False, "provisioner": controller("retained")}
    await clean_up(db, owner, vm, source="dispatcher_vm_recycle", **keep)
    await recorded(db, owner, status="deleted", rootdisk="kept")
    waits = next_vm == "waits"
    changed = {
        "request_id": str(uuid4()),
        "provision_generation": str(uuid4()),
        "state": "queued" if waits else "settled",
        "reason": None if waits else "creation_never_issued",
        "expected_pvc_uid": identity["pvc_uid"],
        **dict.fromkeys(
            (
                "creation_admission_id",
                "observed_vm_uid",
                "observed_pvc_uid",
                "ready_at",
                "resolved_at" if waits else "ready_at",
            )
        ),
    }
    if next_vm == "on_another_disk":
        changed["expected_pvc_uid"] = str(uuid4())
    async with db.acquire() as conn, conn.transaction():
        await conn.execute("SET LOCAL session_replication_role=replica")
        await conn.execute(
            "INSERT INTO vm_creation_retries SELECT (jsonb_populate_record(r,"
            "$2::jsonb||jsonb_build_object('created_at',clock_timestamp(),"
            "'boot_counted',FALSE))).* FROM vm_creation_retries r WHERE request_id=$1",
            request_id,
            json.dumps(changed),
        )

    if next_vm != "never_made":
        with pytest.raises(asyncpg.CheckViolationError, match="current authority"):
            await typed_purge(db, owner, vm, controller("purged"))
        return
    await typed_purge(db, owner, vm, controller("purged"))

    rows = await creations(db, owner)
    kinds = [(await evidence(db, row["request_id"]))["kind"] for row in rows]
    assert kinds == ["retained_late_purge", "never_issued"]


async def waits_for_its_first_vm(db, monkeypatch, kind, lane="pinned"):
    """``no_quotas``: nothing but the creation is recorded. ``had_room``: its room was
    reserved. ``allowed``: the controller was told to make it, and nothing was sent.
    ``child``: a critic, whose Job ends it. ``child_in_repository``: it works in the
    repository of that Job."""
    monkeypatch.setenv("CHECKPOINTER_BACKEND", "postgres")
    policy, inventory, _, _ = await whole.environment(db)
    if kind == "no_quotas":
        retry = await creation.admit(db, *await creation.admitted_job(db, lane=lane))
    else:
        retry = await whole.waiter(db, policy, inventory, lane=lane)
    owner, request_id = retry["job_id"], str(retry["request_id"])
    if kind in ("had_room", "allowed"):
        assert (await policy.admit(request_id=request_id))["action"] == "admitted"
    if kind == "allowed":
        store = VMCreationRetryStore(db)
        [claim] = await store.claim_due(limit=1)
        allowed = await store.authorize_controller(
            request_id=request_id,
            claim_token=str(claim["claim_token"]),
            observed={
                "job_id": str(owner),
                "provision_generation": str(claim["provision_generation"]),
                "request_digest": claim["request_digest"],
                "controller_configuration_digest": claim[
                    "controller_configuration_digest"
                ],
                "expected_pvc_uid": None,
            },
        )
        assert allowed["allowed"], allowed
    if kind.startswith("child"):
        parent = await db.fetchval(
            "INSERT INTO jobs(description,status) VALUES('its job','failed') "
            "RETURNING id"
        )
        await db.execute("UPDATE jobs SET parent_job_id=$2 WHERE id=$1", owner, parent)
        if kind == "child_in_repository":
            name = f"job-{str(parent)[:8]}"
            await db.execute(
                "UPDATE jobs SET repo_name=$2,context=jsonb_set(context,"
                "'{git_remote_url}',to_jsonb($3::text)) WHERE id=$1",
                owner,
                name,
                f"https://git.example/srw/{name}.git",
            )
    if lane == "stateless":
        await db.execute(
            "INSERT INTO run_queue(unit_id,unit_kind,state) "
            "VALUES($1,'worker_batch','queued') ON CONFLICT (unit_id) DO NOTHING",
            owner,
        )
    return policy, retry


async def its_delete_begins(db, owner):
    """The mark and the closed queue row, as the first step of a Delete in the shared
    pool leaves them."""
    await db.execute(
        "INSERT INTO run_queue(unit_id,unit_kind,state) VALUES($1,'worker_batch','done') "
        "ON CONFLICT(unit_id) DO UPDATE SET state='done'",
        owner,
    )
    await db.execute(
        "UPDATE jobs SET context=context||'{\"_stateless_delete_pending\":true}' "
        "WHERE id=$1",
        owner,
    )


async def is_given_up(db, policy, retry, *, asked=False):
    """What the background does with the creation of a Job that has ended."""
    request_id = str(retry["request_id"])
    if not asked:
        await db.execute("SELECT request_vm_creation_retry_cancel($1)", retry["job_id"])
    await VMResourceWaiterMaintenance(policy).maintain(request_id=request_id)
    settled = await VMCreationRetryStore(db).settle_never_issued(request_id=request_id)
    assert settled["settled"], settled


async def nothing_to_clean_up(db, owner, generation, *, written=True):
    """The finished clean-up of a VM and a disk that never were."""
    identity = SimpleNamespace(
        provision_generation=generation, vm_uid=None, rootdisk_pvc_uid=None
    )
    _, _, request_id, digest, _ = vm_cleanup_request_identity(
        owner_kind="job",
        owner_id=owner,
        identity=identity,
        source="job_terminal_vm_release",
        purge_disk=True,
    )
    store = VMWorkspaceRecoveryStore(db)
    permit = await store.acquire_cleanup_permit(
        owner_kind="job",
        owner_id=owner,
        pvc_uid=None,
        request_id=request_id,
        source="job_terminal_vm_release",
        intent_digest=digest,
    )
    assert permit.allowed, permit
    await store.complete_cleanup_permit(permit.admission_id, outcome="completed")
    if written:
        await db.execute(
            "UPDATE jobs SET context=jsonb_set(context,'{vm,status}','\"deleted\"') "
            "WHERE id=$1",
            owner,
        )
    return permit.admission_id


async def made_no_vm(db, owner, generation):
    return await db.fetchval(
        "SELECT job_vm_creation_never_issued_terminal_source($1,$2)", owner, generation
    )


A_BUNDLE = (
    "INSERT INTO worker_batch_attempts(job_id,lease_token,claimed_attempt,"
    "bundle_authorized_at,authority_digest) VALUES($1,992,1,now(),'sha256:late')"
)
AN_EXECUTION = (
    "INSERT INTO srw_execution_attempts(execution_id,attempt,pod_name,phase) "
    "SELECT execution_id,1,'pod-'||execution_id,'Running' FROM vm_creation_retries "
    "WHERE job_id=$1 ORDER BY created_at LIMIT 1"
)

FIRST_VMS = pytest.mark.parametrize(
    "kind", ["no_quotas", "had_room", "allowed", "child", "child_in_repository"]
)


@pytest.mark.asyncio
@FIRST_VMS
@pytest.mark.parametrize("status", ["failed", "cancelled"])
async def test_a_job_whose_first_vm_was_never_made_can_be_deleted(
    db, monkeypatch, kind, status
):
    lane = "stateless" if status == "cancelled" else "pinned"
    policy, retry = await waits_for_its_first_vm(db, monkeypatch, kind, lane)
    owner, generation = retry["job_id"], str(retry["provision_generation"])
    if status == "cancelled":
        assert (await db.cancel_stateless_job(str(owner)))[0]
    else:
        await db.execute("UPDATE jobs SET status='failed' WHERE id=$1", owner)
    assert not await made_no_vm(db, owner, generation)
    await is_given_up(db, policy, retry, asked=status == "cancelled")
    # Only a finished clean-up speaks for it, like for every other VM.
    assert not await made_no_vm(db, owner, generation)
    assert await evidence(db, retry["request_id"]) is None

    cleanup = await nothing_to_clean_up(db, owner, generation)
    assert await made_no_vm(db, owner, generation)
    if lane == "stateless":
        await its_delete_begins(db, owner)

    proof = await evidence(db, retry["request_id"])
    assert (proof["kind"], proof["vm_uid"], proof["pvc_uid"]) == (
        "never_issued",
        None,
        None,
    )
    assert proof["cleanup_admission_id"] == str(cleanup)
    assert await db.delete_job(str(owner), prepared_stateless=lane == "stateless")
    assert await db.get_job(str(owner)) is None


@pytest.mark.asyncio
@FIRST_VMS
@pytest.mark.parametrize(
    "spoiled",
    [
        "UPDATE jobs SET status='paused' WHERE id=$1",
        "UPDATE jobs SET context=jsonb_set(context,'{vm,vm_uid}',"
        "to_jsonb(gen_random_uuid()::text)) WHERE id=$1",
        "UPDATE vm_creation_retries SET observed_vm_uid=gen_random_uuid() "
        "WHERE job_id=$1",
        "UPDATE vm_creation_retries SET expected_pvc_uid=gen_random_uuid() "
        "WHERE job_id=$1",
        "UPDATE vm_creation_retries SET state='queued',resolved_at=NULL "
        "WHERE job_id=$1",
        "INSERT INTO vm_creation_effects(effect_nonce,request_id,effect_number,"
        "effect_kind,carrier_uid,carrier_namespace,carrier_intent) SELECT "
        "gen_random_uuid(),request_id,9,'vm',gen_random_uuid(),'workers','{}' "
        "FROM vm_creation_retries WHERE job_id=$1",
        A_BUNDLE,
        AN_EXECUTION,
        "UPDATE vm_workspace_cleanup_admissions SET intent_digest='sha256:b' "
        "WHERE owner_id=$1 AND pvc_uid IS NULL",
        "UPDATE jobs SET assigned_agent_id=gen_random_uuid() WHERE id=$1",
        "UPDATE vm_creation_retries SET canonical_request=canonical_request||"
        '\'{"preparation":{"kind":"prepared"}}\' WHERE job_id=$1',
    ],
    ids=[
        "resumed",
        "recorded_vm",
        "seen_vm",
        "a_disk",
        "goes_on",
        "sent_for",
        "a_bundle",
        "an_execution",
        "another_clean_up",
        "an_agent",
        "a_prepared_disk",
    ],
)
async def test_a_first_vm_that_may_have_been_made_is_not_never_made(
    db, monkeypatch, kind, spoiled
):
    policy, retry = await waits_for_its_first_vm(db, monkeypatch, kind)
    owner, generation = retry["job_id"], str(retry["provision_generation"])
    await db.execute("UPDATE jobs SET status='failed' WHERE id=$1", owner)
    await is_given_up(db, policy, retry)
    await nothing_to_clean_up(db, owner, generation)
    assert await made_no_vm(db, owner, generation)

    async with db.acquire() as conn, conn.transaction():
        await conn.execute("SET LOCAL session_replication_role=replica")
        await conn.execute(spoiled, owner)

    assert not await made_no_vm(db, owner, generation)
    if "UPDATE jobs" not in spoiled:
        assert await evidence(db, retry["request_id"]) is None


@pytest.mark.asyncio
@pytest.mark.parametrize("kind", ["had_room", "child"])
async def test_a_first_vm_whose_place_went_to_another_one_is_not_never_made(
    db, monkeypatch, kind
):
    policy, retry = await waits_for_its_first_vm(db, monkeypatch, kind)
    owner, generation = retry["job_id"], str(retry["provision_generation"])
    await db.execute("UPDATE jobs SET status='failed' WHERE id=$1", owner)
    await is_given_up(db, policy, retry)
    await nothing_to_clean_up(db, owner, generation)
    assert await made_no_vm(db, owner, generation)

    async with db.acquire() as conn, conn.transaction():
        await conn.execute("SET LOCAL session_replication_role=replica")
        await conn.execute(
            "UPDATE vm_resource_waiters SET state='cancelled',"
            "reason='generation_changed' WHERE request_id=$1",
            retry["request_id"],
        )

    assert not await made_no_vm(db, owner, generation)
    assert await evidence(db, retry["request_id"]) is None


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "worked",
    ["in_its_vm", "a_critic", "a_critic_before_its_vm", "a_bundle", "an_execution"],
)
async def test_a_wake_of_a_job_that_was_worked_on_somewhere_is_not_never_made(
    db, monkeypatch, worked
):
    """Its bundles name the VM that slept. Whoever worked without one is unknown."""
    job = await waking_job(db, monkeypatch)
    source = await job.ask_for_vm()
    owner, generation = UUID(job.owner), str(source["provision_generation"])
    await db.execute("UPDATE jobs SET status='failed' WHERE id=$1", owner)
    await gives_the_wake_up(db, job, source)
    assert await made_no_vm(db, owner, generation)

    async with db.acquire() as conn, conn.transaction():
        await conn.execute("SET LOCAL session_replication_role=replica")
        if worked.startswith("a_critic"):
            await is_a_childs_bundle(conn, owner)
        else:
            await conn.execute(
                AN_EXECUTION if worked == "an_execution" else A_BUNDLE, owner
            )
        if worked == "a_critic_before_its_vm":
            await conn.execute(
                "UPDATE worker_batch_attempts SET bundle_authorized_at="
                "now()-interval '1 day' WHERE job_id=$1",
                owner,
            )
        if worked == "in_its_vm":
            bound = await conn.execute(
                "INSERT INTO vm_job_worker_delivery_bindings(job_id,lease_token,"
                "request_id,provision_generation,vm_uid,pvc_uid,authority_digest) "
                "SELECT job_id,992,request_id,provision_generation,observed_vm_uid,"
                "observed_pvc_uid,'sha256:late' FROM vm_creation_retries "
                "WHERE job_id=$1 AND state='succeeded'",
                owner,
            )
            assert bound == "INSERT 0 1"

    known = worked in ("in_its_vm", "a_critic")
    assert await made_no_vm(db, owner, generation) is known


@pytest.mark.asyncio
@pytest.mark.parametrize("lane", ["stateless", "pinned"])
@pytest.mark.parametrize(
    "case", ["given_up", "asked", "resumed", "another_job", "a_bundle"]
)
async def test_a_first_vm_whose_settings_were_still_asked_for(db, lane, case):
    """No creation is recorded yet, so nothing but the note on the Job says it."""
    job = await preflight.initial_job(db, lane=lane)
    store = VMCreationPreflightStore(db)
    request, vm = preflight.candidate(job)
    await store.begin(job_id=str(job), request=request, fresh_context=vm)
    generation = vm["provision_generation"]
    await db.execute("UPDATE jobs SET status='cancelled' WHERE id=$1", job)
    if case != "asked":
        assert not await made_no_vm(db, job, generation)
        assert await store.settle_cancelled(limit=10) == 1
    if case == "resumed":
        await db.execute("UPDATE jobs SET status='paused' WHERE id=$1", job)
    if case == "a_bundle":
        await db.execute(A_BUNDLE, job)
    if case == "another_job":
        async with db.acquire() as conn, conn.transaction():
            await conn.execute("SET LOCAL session_replication_role=replica")
            await conn.execute(
                "UPDATE jobs SET context=jsonb_set(context,'{vm,creation_preflight,"
                "job_id}',to_jsonb(gen_random_uuid()::text)) WHERE id=$1",
                job,
            )

    if case != "given_up":
        assert not await made_no_vm(db, job, generation)
        with pytest.raises(asyncpg.CheckViolationError, match="process-zero"):
            await db.execute(
                "UPDATE jobs SET context=context-'vm' WHERE id=$1",
                job,
            )
        return
    assert await made_no_vm(db, job, generation)
    # There is nothing to keep of it: the note may go, and then the Job.
    await db.execute("UPDATE jobs SET context=context-'vm' WHERE id=$1", job)
    if lane == "stateless":
        await its_delete_begins(db, job)
    assert await db.delete_job(str(job), prepared_stateless=lane == "stateless")
    assert await db.get_job(str(job)) is None


WRITES = {
    "the_mark_of_its_delete": "context||'{\"_stateless_delete_pending\":true}'",
    "a_notice": "jsonb_set(context,'{notices}','[{\"kind\":\"a_notice\"}]')",
    "its_retention": 'context||\'{"retention":{"days":30}}\'',
    "the_status_of_the_vm": "jsonb_set(context,'{vm,status}','\"failed\"')",
}


@pytest.mark.asyncio
@pytest.mark.parametrize("stopped", [False, True], ids=["never_made", "it_ran"])
@pytest.mark.parametrize("made", ["first_vm", "first_settings", "next_vm"])
async def test_a_job_whose_vm_was_never_made_can_still_be_written_to(
    db, monkeypatch, made, stopped
):
    """The proof that it never was is no stop: the record may stay as it is. A real
    receipt still keeps the same record from coming back."""
    if made == "first_settings":
        owner = await preflight.initial_job(db)
        store = VMCreationPreflightStore(db)
        request, vm = preflight.candidate(owner)
        await store.begin(job_id=str(owner), request=request, fresh_context=vm)
        generation = vm["provision_generation"]
        await db.execute("UPDATE jobs SET status='cancelled' WHERE id=$1", owner)
        assert await store.settle_cancelled(limit=10) == 1
    elif made == "first_vm":
        policy, retry = await waits_for_its_first_vm(db, monkeypatch, "had_room")
        owner, generation = retry["job_id"], str(retry["provision_generation"])
        await db.execute("UPDATE jobs SET status='failed' WHERE id=$1", owner)
        await is_given_up(db, policy, retry)
        await nothing_to_clean_up(db, owner, generation, written=False)
    else:
        job = await waking_job(db, monkeypatch)
        source = await job.ask_for_vm()
        owner, generation = UUID(job.owner), str(source["provision_generation"])
        await db.execute("UPDATE jobs SET status='failed' WHERE id=$1", owner)
        await gives_the_wake_up(db, job, source)
    assert await made_no_vm(db, owner, generation)
    if stopped:
        await process_zero(db, str(owner), generation)

    for write in WRITES.values():
        statement = f"UPDATE jobs SET context={write} WHERE id=$1"
        if stopped:
            with pytest.raises(asyncpg.CheckViolationError, match="may not be react"):
                await db.execute(statement, owner)
        else:
            assert await db.execute(statement, owner) == "UPDATE 1"


@pytest.mark.asyncio
@pytest.mark.parametrize("ended", ["deleted", "aborted", "suspended", "released"])
async def test_the_record_of_a_vm_that_was_never_made_does_not_come_back(
    db, monkeypatch, ended
):
    policy, retry = await waits_for_its_first_vm(db, monkeypatch, "had_room")
    owner, generation = retry["job_id"], str(retry["provision_generation"])
    await db.execute("UPDATE jobs SET status='failed' WHERE id=$1", owner)
    await is_given_up(db, policy, retry)
    await nothing_to_clean_up(db, owner, generation)
    async with db.acquire() as conn, conn.transaction():
        await conn.execute("SET LOCAL session_replication_role=replica")
        await conn.execute(
            "UPDATE jobs SET context=jsonb_set(context,'{vm,status}',"
            "to_jsonb($2::text)) WHERE id=$1",
            owner,
            ended,
        )
    assert await made_no_vm(db, owner, generation)

    for status in ("ready", "waiting_creation_configuration"):
        for resumed in ("", ",status='paused'"):
            with pytest.raises(asyncpg.CheckViolationError, match="may not be react"):
                await db.execute(
                    "UPDATE jobs SET context=jsonb_set(context,'{vm,status}',"
                    f"to_jsonb($2::text)){resumed} WHERE id=$1",
                    owner,
                    status,
                )
    # It can still be written to, and it can still be deleted.
    for write in list(WRITES.values())[:3]:
        assert (
            await db.execute(f"UPDATE jobs SET context={write} WHERE id=$1", owner)
            == "UPDATE 1"
        )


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
@pytest.mark.parametrize("machine", ["had_one", "never_had_one"])
async def test_a_clean_up_that_another_pass_finishes_first_is_finished(
    db, monkeypatch, machine
):
    """The other one releases the charge while this one waits for the controller. Only
    a VM that had a machine leaves the receipt of its stop."""
    if machine == "had_one":
        owner, request_id, vm, controller = await awake_job(db, monkeypatch)
        answers = controller("retained").attest_vm_cleanup_stop
        identity = identity_of(vm, vm["pvc_uid"])
    else:
        job = await waking_job(db, monkeypatch)
        vm = await job.make_vm(bound=False)
        owner, identity = job.owner, identity_of(vm, job.identity["pvc_uid"])
        await ends(db, owner)
        await process_zero(db, owner, vm["generation"])
        request_id = (await creations(db, owner))[-1]["request_id"]

        async def answers(candidate):
            return {**await job._gone(candidate), "vmi_uid": None, "launcher_uid": None}

    asked = []

    async def finishes():
        await clean_up(
            db,
            owner,
            identity,
            source="dispatcher_vm_recycle",
            purge=False,
            provisioner=SimpleNamespace(attest_vm_cleanup_stop=overtaken),
        )
        return await db.fetchrow(
            "SELECT state,release_evidence->>'kind' AS proof "
            "FROM vm_resource_reservations WHERE request_id=$1",
            request_id,
        )

    async def overtaken(candidate):
        asked.append(candidate)
        if len(asked) == 1:
            assert (await finishes())["state"] == "released"
        return await answers(candidate)

    charge = await finishes()

    assert len(asked) == 2
    assert charge["state"] == "released"
    assert charge["proof"] == (
        "exact_cleanup_compute_absent"
        if machine == "had_one"
        else "exact_cleanup_unbound_absent"
    )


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
@pytest.mark.parametrize(
    "stopped_by", ["sleep", "clean_up", "its_delete", "another_vm", "nobody"]
)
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
        if stopped_by == "nobody":
            await conn.execute(
                "DELETE FROM managed_repository_process_zero_receipts "
                "WHERE owner_id=$1",
                UUID(job.owner),
            )
    if stopped_by == "clean_up":
        await clean_up(
            db, job.owner, slept(job), source="dispatcher_vm_recycle", purge=False
        )
    purge = await clean_up(
        db, job.owner, slept(job), source="job_terminal_vm_release", purge=True
    )
    if stopped_by == "another_vm":
        # Of the same disk, and not of this VM.
        async with db.acquire() as conn, conn.transaction():
            await conn.execute("SET LOCAL session_replication_role=replica")
            await conn.execute(
                "UPDATE vm_workspace_cleanup_admissions SET intent_digest="
                "vm_job_cleanup_intent_digest(owner_id,$2::uuid,gen_random_uuid(),"
                "pvc_uid,source,true) WHERE id=$1",
                purge["id"],
                row["provision_generation"],
            )
    proof = await evidence(db, row["request_id"])
    if stopped_by in ("another_vm", "nobody"):
        assert proof is None
        return
    assert proof["kind"] == "physical_stop"
    assert proof["cleanup_admission_id"] == str(purge["id"])
    kept = {"sleep": "retained", "clean_up": "retained", "its_delete": "purged"}
    assert proof["stop"]["disk"] == kept[stopped_by]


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


# --- a Job that was approved while its VM slept -------------------------------


async def approved_asleep(db, monkeypatch, *, recorded=True, missing=False):
    """Its decision names the command of its last report, and its disk is purged, or
    the controller did not find it."""
    job = await sleeping_job(db, monkeypatch)
    owner, command = UUID(job.owner), uuid4()
    async with db.acquire() as conn, conn.transaction():
        await conn.execute("SET LOCAL session_replication_role=replica")
        await conn.execute(
            "INSERT INTO job_completion_commands(id,job_id,report_seq,"
            "client_report_id,payload,payload_digest,accepted_lease_token,"
            "requested_by,state,outcome,finalized_at,deadline_at,code_version) "
            "VALUES($1,$2,1,gen_random_uuid(),'{}',$3,71,'review','done','{}',"
            "now(),now(),'review')",
            command,
            owner,
            "sha256:" + "a" * 64,
        )
        await conn.execute(
            "UPDATE vm_idle_operations SET terminal_source_command_id=$2,"
            "terminal_decided_at=now(),storage_disposition='retention_unknown',"
            "terminal_publication='{\"version\":1}' WHERE id=$1",
            job.id,
            command,
        )
    await ends(db, job.owner, status="completed")
    if missing:
        await its_disk_is_missing(db, job)
    else:
        await clean_up(db, job.owner, slept(job), source="public_vm_delete", purge=True)
    if not recorded:
        async with db.acquire() as conn, conn.transaction():
            await conn.execute("SET LOCAL session_replication_role=replica")
            for table in ("vm_creation_retries", "vm_job_creation_owners"):
                await conn.execute(f"DELETE FROM {table} WHERE job_id=$1", owner)
            await conn.execute(
                "UPDATE jobs SET context=jsonb_set(context #- '{vm,creation_request_id}'"
                " #- '{vm,creation_preflight}','{vm,rootdisk}','\"purged\"') WHERE id=$1",
                owner,
            )
    return job


async def its_disk_is_missing(db, job):
    await db.execute(
        "INSERT INTO vm_workspace_cleanup_admissions(id,owner_kind,owner_id,pvc_uid,"
        "source,request_id,intent_digest,completed_at,outcome) "
        "SELECT gen_random_uuid(),'job',$1::uuid,$2::uuid,'job_kept_disk_missing',"
        "gen_random_uuid(),vm_job_cleanup_intent_digest($1::uuid,$3::uuid,$4::uuid,"
        "$2::uuid,'job_kept_disk_missing',false),clock_timestamp(),'missing'",
        UUID(job.owner),
        UUID(job.identity["pvc_uid"]),
        UUID(job.identity["generation"]),
        UUID(job.identity["vm_uid"]),
    )


LET_GO = (
    "UPDATE vm_idle_operations SET terminal_source_command_id=NULL,"
    "terminal_decided_at=NULL,storage_disposition=NULL,terminal_publication=NULL,"
    "terminal_published_at=NULL,terminal_publication_retry_after=NULL"
)


@pytest.mark.asyncio
@pytest.mark.parametrize("kind", ["recorded", "older", "disk_missing"])
async def test_a_job_that_was_approved_in_its_sleep_can_be_deleted(
    db, monkeypatch, kind
):
    job = await approved_asleep(
        db, monkeypatch, recorded=kind != "older", missing=kind == "disk_missing"
    )
    before = dict(await job.operation())

    assert await db.delete_job(
        job.owner,
        prepared_stateless=True,
        vm_proof={"provision_generation": job.identity["generation"]},
    )

    assert await db.get_job(job.owner) is None
    left = dict(await job.operation())
    changed = {key for key in left if left[key] != before[key]}
    assert changed == {
        "terminal_source_command_id",
        "terminal_decided_at",
        "storage_disposition",
        "terminal_publication",
    }
    assert left["stop_evidence"] is not None


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "spoiled",
    [
        None,
        "UPDATE vm_idle_operations SET phase='suspended',closed_at=NULL WHERE id=$1",
        "UPDATE vm_idle_operations SET pvc_uid=gen_random_uuid() WHERE id=$1",
        "UPDATE vm_workspace_cleanup_admissions SET pvc_uid=gen_random_uuid() "
        "WHERE source='public_vm_delete' AND $1::uuid IS NOT NULL",
        "UPDATE vm_workspace_cleanup_admissions SET completed_at=NULL,outcome=NULL "
        "WHERE source='public_vm_delete' AND $1::uuid IS NOT NULL",
        "DELETE FROM vm_job_creation_terminal_packets WHERE $1::uuid IS NOT NULL",
        "UPDATE vm_job_creation_owners SET deleted_at=NULL,deletion_receipt=NULL "
        "WHERE $1::uuid IS NOT NULL",
    ],
    ids=[
        "nothing",
        "open_operation",
        "another_disk_held",
        "another_disk_purged",
        "purge_not_finished",
        "no_proof",
        "no_delete",
    ],
)
async def test_a_decision_goes_only_with_its_job_and_its_disk(db, monkeypatch, spoiled):
    class Undo(Exception):
        pass

    job, went = await approved_asleep(db, monkeypatch), []
    async with db.acquire() as conn:
        outer = conn.transaction()
        await outer.start()
        await db._capture_vm_job_delete_audit(
            conn,
            UUID(job.owner),
            status="completed",
            deletion_reason="test",
            prepared_stateless=True,
        )
        if spoiled is not None:
            await conn.execute("SET LOCAL session_replication_role=replica")
            assert (await conn.execute(spoiled, job.id))[-2:] != " 0"
            await conn.execute("SET LOCAL session_replication_role=origin")
        for more in ("", ",reason='other'", ",stop_evidence='{}'"):
            try:
                async with conn.transaction():
                    await conn.execute(f"{LET_GO}{more} WHERE id=$1", job.id)
                    went.append(more)
                    raise Undo
            except Undo:
                pass
            except asyncpg.CheckViolationError as refused:
                assert "retention identity is immutable" in str(refused)
        await outer.rollback()
    # And with it nothing else of the row.
    assert went == ([""] if spoiled is None else [])


@pytest.mark.asyncio
async def test_a_decision_is_not_let_go_while_its_job_stays(db, monkeypatch):
    """The mark that allows it cannot be committed without the Delete."""
    job = await approved_asleep(db, monkeypatch)
    before = dict(await job.operation())

    with pytest.raises(asyncpg.CheckViolationError, match="must commit together"):
        async with db.acquire() as conn, conn.transaction():
            await db._capture_vm_job_delete_audit(
                conn,
                UUID(job.owner),
                status="completed",
                deletion_reason="test",
                prepared_stateless=True,
            )
            await conn.execute(LET_GO + " WHERE id=$1", job.id)
    assert dict(await job.operation()) == before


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
