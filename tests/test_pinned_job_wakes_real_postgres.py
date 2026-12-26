"""A charged Job on the pinned lane gets its VM back.

It keeps the name of its agent while it waits, also when that agent was stopped with
the VM. The creation of its next VM took that name for an agent that still works.
"""

from __future__ import annotations

import json
from datetime import datetime, timezone
from uuid import UUID, uuid4

import pytest

from orchestrator.services.vm_creation_dispatch import handle_creation_pending
from orchestrator.services.vm_creation_retry_store import VMCreationRetryConflict
from tests.test_vm_idle_access_wake_lineage_real_postgres import access_only_cycle
from tests.test_vm_idle_admission_handoff_real_postgres import resolve_wake
from tests.test_vm_idle_wake_limit_real_postgres import (
    WakingJob,
    _base_db,  # noqa: F401
    _db_fixture,  # noqa: F401
    _schema_applied,  # noqa: F401
    db as _db,
    pg_dsn,  # noqa: F401
    postgres_db_fixture,  # noqa: F401
    runtime_schema,  # noqa: F401
    whole_schema,  # noqa: F401
)
from tests.test_vm_resource_job_runtime_real_postgres import charged_pinned_idle_wait

db = _db


class Asleep(Exception):
    pass


async def pinned_job_asleep(db, monkeypatch):
    """Its agent is proven to be stopped, then its VM."""
    policy, retry, _, episode, identity = await charged_pinned_idle_wait(
        db, monkeypatch
    )
    monkeypatch.setenv(
        "VM_RESOURCE_ADMISSION_CONFIG", json.dumps(policy.policy_document)
    )

    async def stays_asleep():
        raise Asleep

    with pytest.raises(Asleep):
        await access_only_cycle(
            db, retry["job_id"], episode, identity, pinned=True, open_wake=stays_asleep
        )
    operation = await db.fetchrow(
        "SELECT * FROM vm_idle_operations WHERE owner_id=$1", retry["job_id"]
    )
    assert operation["phase"] == "suspended"
    return WakingJob(db, monkeypatch, policy, retry, operation, identity)


async def pinned_job_that_wakes(db, monkeypatch):
    """Somebody opens its workspace."""
    job = await pinned_job_asleep(db, monkeypatch)
    assert await job.service.store.request_wake(job.owner, execution_requested=False)
    return job


async def the_prober_reached_it(db, job, vm):
    """``WakingJob`` leaves out what the controller has seen of the VM it made, and
    what the prober writes besides the state."""
    seen = {
        "uid": vm["vm_uid"],
        "pvc_uid": job.identity["pvc_uid"],
        "name": f"agent-vm-{job.owner}",
        "namespace": "workers",
        "cloud_init_uid": str(uuid4()),
        "ssh_host_key_fingerprint": "SHA256:" + "A" * 43,
    }
    async with db.acquire() as conn, conn.transaction():
        await conn.execute("SET LOCAL session_replication_role=replica")
        await conn.execute(
            "INSERT INTO vm_creation_effects(effect_nonce,request_id,effect_number,"
            "effect_kind,carrier_uid,carrier_namespace,carrier_intent,state,evidence,"
            "resolved_at) SELECT gen_random_uuid(),request_id,3,'vm',"
            "gen_random_uuid(),'workers','{}','observed',$2::jsonb,clock_timestamp() "
            "FROM vm_creation_retries WHERE provision_generation=$1",
            UUID(vm["generation"]),
            json.dumps(seen),
        )
        await conn.execute(
            "UPDATE vm_creation_retries SET boot_counted=TRUE "
            "WHERE provision_generation=$1",
            UUID(vm["generation"]),
        )
    assert await db.merge_vm_context_if_provision_generation(
        job.owner,
        vm["generation"],
        {
            "vm_name": seen["name"],
            "namespace": seen["namespace"],
            "cloud_init_secret_uid": seen["cloud_init_uid"],
            "pod_ip": "10.42.0.92",
            "ssh_registration_id": uuid4().hex,
            "ssh_verified_at": datetime.now(timezone.utc).isoformat(),
        },
    )
    assert await job.ready()


@pytest.mark.asyncio
async def test_a_pinned_job_gets_its_next_vm(db, monkeypatch):
    job = await pinned_job_that_wakes(db, monkeypatch)
    row = await db.fetchrow(
        "SELECT execution_lane,assigned_agent_id FROM jobs WHERE id=$1",
        UUID(job.owner),
    )
    assert row["execution_lane"] == "pinned"
    assert row["assigned_agent_id"] == (await job.operation())["pinned_agent_id"]

    vm = await job.make_vm()

    assert vm["generation"] == str((await job.operation())["wake_generation"])
    await job.tick()
    assert await job.ready()
    await job.tick()
    await job.tick()
    assert (await job.operation())["phase"] == "ready" and job.deletes == []


@pytest.mark.asyncio
async def test_a_reply_starts_a_pinned_job_on_its_disk_with_a_new_agent(
    db, monkeypatch
):
    """From the reply until another agent has the Job, as the dispatcher goes on."""
    job = await pinned_job_asleep(db, monkeypatch)
    assert await job.answer("go on")

    vm = await job.make_vm()
    await the_prober_reached_it(db, job, vm)
    await job.tick()
    await job.tick()

    assert (await job.operation())["phase"] == "ready" and job.deletes == []
    row = await db.get_job(job.owner)
    assert (row["status"], row["assigned_agent_id"]) == ("paused", None)
    context = await job.context()
    assert context["queued_feedback"] == "go on"
    assert context["vm"]["rootdisk_pvc_uid"] == job.identity["pvc_uid"]
    assert context["_vm_creation_pending"] == str(
        (await job.operation())["wake_request_id"]
    )

    assert await handle_creation_pending(row, db=db)
    assert "_vm_creation_pending" not in await job.context()
    assert not await handle_creation_pending(await db.get_job(job.owner), db=db)
    another = await db.fetchval(
        "INSERT INTO agents(config_name,hostname,status) "
        "VALUES('worker_base','the-next-agent','ready') RETURNING id"
    )
    assert await db.claim_job_for_agent(job.owner, str(another))
    assert (await db.get_job(job.owner))["assigned_agent_id"] == another


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "damage",
    [
        "UPDATE jobs SET assigned_agent_id=$2 WHERE id=$1",
        "UPDATE vm_idle_operations SET pinned_stop_verified_at=NULL,"
        "pinned_stop_evidence=NULL WHERE owner_id=$1 AND $2::uuid IS NOT NULL",
        "UPDATE vm_idle_operations SET pinned_stop_evidence=jsonb_set("
        "pinned_stop_evidence,'{pod_uid}',to_jsonb($2::uuid::text)) WHERE owner_id=$1",
        "UPDATE jobs SET execution_lane='stateless' WHERE id=$1 "
        "AND $2::uuid IS NOT NULL",
    ],
    ids=[
        "another_agent",
        "its_agent_may_still_run",
        "another_pod_was_stopped",
        "in_the_shared_pool",
    ],
)
async def test_an_agent_that_may_work_in_the_vm_still_holds_the_wake(
    db, monkeypatch, damage
):
    job = await pinned_job_that_wakes(db, monkeypatch)
    assert await job.tick() == 1
    async with db.acquire() as conn, conn.transaction():
        await conn.execute("SET LOCAL session_replication_role=replica")
        assert await conn.execute(damage, UUID(job.owner), uuid4()) == "UPDATE 1"

    with pytest.raises(VMCreationRetryConflict, match="idle_wake_unproven"):
        await resolve_wake(
            db, monkeypatch, job.policy, await job.operation(), job.identity
        )
