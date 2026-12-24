"""A Job gets its next VM after the first one was replaced, or was cut off.

On real PostgreSQL, with the chart's default (no durable creation), the real
dispatcher, provisioner, controller handlers and controls. Only Kubernetes, the
guest and the clock are faked.
"""
# ruff: noqa: F811 -- imported pytest fixtures and their parameter names

from __future__ import annotations

import contextlib
import dataclasses
import functools
import json
import logging
import time
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import UUID, uuid4

import httpx
import pytest

from orchestrator.services import job_dispatcher, job_workspace_runtime
from orchestrator.services import vm_provisioner as vm_provisioner_module
from orchestrator.services import vm_thread_legacy_absence as legacy
from orchestrator.services.vm_creation_retry_store import VMCreationRetryConflict
from orchestrator.services.workspace_lifecycle import WorkspaceNetworkUnavailable
from shared.vm_lifecycle_auth import AUTH_FIELD, sign_payload, unsigned_payload
from shared.vm_provisioning_phases import observe_provisioning
from tests import test_b11_job_dispatcher as dispatch_tests
from tests import test_kept_disk_survives_failed_creation_real_postgres as kept
from tests.test_job_end_saves_first_real_postgres import _unchecked
from tests.test_job_vm_never_made_real_postgres import (
    BEFORE,
    LANES,
    THEN,
    Killed,
    _asked_to_wait,
    _goes_on,
    _job,
    no_wait,  # noqa: F401
)
from tests.test_silent_vm_replaced_real_postgres import (
    Clock,
    Guest,
    _dispatch,
    _freed,
    _silent_job,
    _ticks_until,
)
from tests.test_vm_lifecycle_cleanup_real_postgres import (
    _schema_applied,  # noqa: F401
    _set_vm,
    _vm,
    controller_settings,  # noqa: F401
    db as _db_fixture,
    pg_dsn,  # noqa: F401
    postgres_db_fixture,  # noqa: F401
    profiled_idle_image_policy,  # noqa: F401
)
from tests.test_vm_not_replaced_real_postgres import _no_pause  # noqa: F401
from tests.test_vm_provisioning_phases import running

db = _db_fixture
lanes = pytest.mark.parametrize("lane", LANES)
befores = pytest.mark.parametrize("before", BEFORE)

NAMED = ("provision_generation", "vm_uid", "rootdisk_pvc_uid", "namespace")


def _dispatcher_of(db, provisioner):
    return dataclasses.replace(
        dispatch_tests._deps(db, stateless_worker_enabled=True),
        vm_provisioner=provisioner,
        completion_control_boundary=SimpleNamespace(dispatch_guard_kwargs=dict),
        check_vm_permission=AsyncMock(),
        fail_vm_parked_job=functools.partial(
            job_workspace_runtime.fail_vm_parked_job,
            dependencies=SimpleNamespace(store=db),
        ),
    )


class Dispatcher:
    """The real one, at a time of our own."""

    def __init__(self, monkeypatch, job):
        self.job, self.clock = job, Clock(monkeypatch)
        monkeypatch.setattr(job_dispatcher, "time", vm_provisioner_module.time)
        self.dependencies = _dispatcher_of(job.db, job.provisioner)

    async def passes(self, times=1, *, after_s=15):
        for _ in range(times):
            self.clock.now += after_s
            await _dispatch(self.dependencies)
        return await self.job.record()


async def _write(job, **values):
    await job.db.execute(
        "UPDATE jobs SET context=jsonb_set(context,'{vm}',"
        "context->'vm' || $2::jsonb) WHERE id=$1",
        UUID(job.owner),
        json.dumps(values),
    )


def _started(job, vm, before, disk):
    """This VM was made, after the one of ``before``, on the same disk."""
    assert (vm["status"], vm["rootdisk_pvc_uid"]) == ("created", disk)
    assert vm["identity_provision_generation"] == vm["provision_generation"]
    assert vm["provision_generation"] != before["provision_generation"]
    assert vm["vm_uid"] not in {None, before.get("vm_uid")}
    name = f"agent-vm-{job.owner}"
    made = job.cluster.objects["virtualmachines", name]["metadata"]
    assert made["uid"] == vm["vm_uid"]
    assert job.disk_uid == disk


# --- after a VM that was replaced --------------------------------------------


async def _does_not_boot(job, dispatcher):
    """Its first VM waits for a node, until the dispatcher takes it away."""
    first = await dispatcher.passes()
    name = f"agent-vm-{job.owner}"
    machine = job.cluster.put("virtualmachineinstances", name)["metadata"]["uid"]
    job.cluster.put(
        "pod", f"virt-launcher-{name}", owned_by=("VirtualMachineInstance", machine)
    )
    seen = running(
        owner_id=job.owner, vmi_uid=machine, **{key: first[key] for key in NAMED}
    )
    await _write(
        job,
        status="starting",
        provisioning_revision=1,
        provisioning=observe_provisioning(None, seen, now=100),
    )
    assert (await dispatcher.passes())["retirement_cleanup_pending"] is True
    assert ("virtualmachines", name) not in job.cluster.objects
    job.cluster.machines_stop()
    freed = await dispatcher.passes(after_s=100)
    assert (freed["status"], freed["retirement_cleanup_pending"]) == ("deleted", False)
    assert freed["rootdisk"] == "kept"
    return first


@pytest.mark.asyncio
@lanes
@befores
async def test_after_one_that_did_not_boot(db, monkeypatch, before, lane):
    job = await _job(db, monkeypatch, before, lane)
    dispatcher = Dispatcher(monkeypatch, job)
    Guest(monkeypatch).says = "silent"
    first = await _does_not_boot(job, dispatcher)
    disk = first["rootdisk_pvc_uid"]
    assert disk == job.disk_uid

    vm = await dispatcher.passes()

    _started(job, vm, first, disk)
    assert vm["replaced_vm"]["vm_uid"] == first["vm_uid"]
    assert job.requests.count("POST") == 2
    # And no third one.
    assert (await dispatcher.passes(3))["vm_uid"] == vm["vm_uid"]
    assert job.requests.count("POST") == 2


def _makes_vms(controller):
    """The controller of the tests for a silent VM also answers a creation."""
    asked = []

    async def answers(request):
        body = json.loads(request.content)
        wanted = unsigned_payload(body)
        asked.append(wanted)
        controller.identity = {
            "generation": wanted["provision_generation"],
            "vm_uid": str(uuid4()),
            "pvc_uid": controller.identity["pvc_uid"],
        }
        controller.vm_present, controller.vmi_uid = True, str(uuid4())
        return httpx.Response(
            200,
            json=sign_payload(
                {
                    "status": "created",
                    "vm_name": f"agent-vm-{wanted['job_id']}",
                    "namespace": "srw",
                    "provision_generation": wanted["provision_generation"],
                    "vm_uid": controller.identity["vm_uid"],
                    "rootdisk_pvc_uid": controller.identity["pvc_uid"],
                },
                direction="response",
                operation="create",
                secret=controller._lifecycle_hmac_secret,
                correlation_id=body[AUTH_FIELD]["request_id"],
            ),
        )

    controller._http_client = httpx.AsyncClient(
        transport=httpx.MockTransport(answers), base_url="http://controller.test"
    )
    return asked


@pytest.mark.asyncio
@lanes
@pytest.mark.parametrize("says", ["silent", "stops"])
async def test_after_one_that_was_silent(db, monkeypatch, lane, says):
    """The tests of the replacement itself end where the next VM is asked for."""
    owner, controller, guest, dispatcher = await _silent_job(db, monkeypatch, lane)
    disk = controller.identity["pvc_uid"]
    # Its first VM was not made by the durable creation either.
    await _set_vm(db, owner, creation_request_id=None, creation_preflight=None)
    guest.says = says
    await _ticks_until(_freed(db, owner), dispatcher)
    before = await _vm(db, owner)
    asked = _makes_vms(controller)
    monkeypatch.setattr(job_dispatcher, "time", vm_provisioner_module.time)
    dependencies = _dispatcher_of(db, controller)

    for _ in range(5):
        dispatcher.clock.now += 15
        await _dispatch(dependencies)

    vm = await _vm(db, owner)
    assert (vm["status"], vm["rootdisk_pvc_uid"]) == ("created", disk)
    assert vm["vm_uid"] == controller.identity["vm_uid"] != before["vm_uid"]
    assert [one["provision_generation"] for one in asked] == [
        vm["provision_generation"]
    ]
    assert vm["provision_generation"] != before["provision_generation"]


@pytest.mark.asyncio
@lanes
@befores
async def test_after_the_proof_that_the_last_one_was_never_made(
    db, monkeypatch, before, lane
):
    """The proof puts the record of the VM before back. The Job still waits."""
    job = await _job(db, monkeypatch, before, lane)
    disk = job.disk_uid
    repaired = job.breaks("vm")
    assert not await job.start()
    failed = await job.record()
    repaired()
    assert await legacy.job_without_failed_vm(
        await job.row(), store=db, vm_provisioner=job.provisioner
    )
    assert await job.status() == "created"

    vm = await Dispatcher(monkeypatch, job).passes(2)

    _started(job, vm, failed, disk or job.disk_uid)


async def _has_an_execution(db, owner):
    """A durable creation is one of the Job's execution."""
    await db.execute(
        "INSERT INTO srw_execution_specs(id,work_kind,work_id,document,resolved,"
        "revision,harness_adapter) VALUES($1,'Job',$2,'{}',$3::jsonb,'1','srw/v1')",
        uuid4(),
        UUID(str(owner)),
        json.dumps({"spec": {"timeoutSeconds": 3600}}),
    )


@pytest.mark.asyncio
@lanes
@pytest.mark.parametrize("left", ["nothing", "a_new_disk", "the_disk_before"])
async def test_after_a_failed_one_where_creations_are_durable_by_now(
    db, monkeypatch, tmp_path, left, lane
):
    """The administrator turned ``creationRetryEnabled`` on after it failed."""
    job = await _job(db, monkeypatch, "nothing", lane)
    if left == "the_disk_before":
        Guest(monkeypatch).says = "silent"
        await _does_not_boot(job, Dispatcher(monkeypatch, job))
    before = job.disk_uid
    repaired = job.breaks("never_sent" if left == "nothing" else "vm")
    await job.fails_to_start()
    repaired()
    assert (job.disk_uid is None) is (left == "nothing")
    monkeypatch.setenv("VM_CREATION_RETRY_ENABLED", "true")

    assert await job.resume(tmp_path) == (200, "queued")
    assert job.disk_uid == before

    await _has_an_execution(db, job.owner)
    answer = await job.start()
    assert answer["status"] == "creation_pending"
    asked = (await job.record())["creation_preflight"]
    assert asked["expected_pvc_uid"] == before


async def _never_made(db, monkeypatch, lane):
    job = await _job(db, monkeypatch, "nothing", lane)
    repaired = job.breaks("never_sent")
    assert not await job.start()
    repaired()
    return job


@pytest.mark.asyncio
@lanes
async def test_a_generation_with_its_receipt_is_not_used_again(db, monkeypatch, lane):
    """Also where an older version left it as the record of now, without a VM."""
    job = await _never_made(db, monkeypatch, lane)
    assert await legacy.job_without_failed_vm(
        await job.row(), store=db, vm_provisioner=job.provisioner
    )
    await _unchecked(
        db,
        "UPDATE jobs SET context=(context-'last_vm')||"
        "jsonb_build_object('vm',context->'last_vm') WHERE id=$1",
        UUID(job.owner),
    )
    proven = await job.record()
    assert proven["status"] == "deleted"

    vm = await Dispatcher(monkeypatch, job).passes(2)

    _started(job, vm, proven, job.disk_uid)


@pytest.mark.asyncio
@lanes
async def test_a_durable_creation_wants_the_receipt(db, monkeypatch, lane):
    """The VM of a failed creation may still come up."""
    job = await _never_made(db, monkeypatch, lane)
    await _unchecked(
        db,
        "UPDATE jobs SET context=(context-'vm')||"
        "jsonb_build_object('last_vm',context->'vm') WHERE id=$1",
        UUID(job.owner),
    )
    await _has_an_execution(db, job.owner)
    monkeypatch.setenv("VM_CREATION_RETRY_ENABLED", "true")

    with pytest.raises(VMCreationRetryConflict):
        await job.start()


# --- a try that was cut off --------------------------------------------------


@contextlib.contextmanager
def _cut_off(job, monkeypatch, where):
    """The next creation does not get further than this."""
    with monkeypatch.context() as once:
        target, name, how = {
            "network": (
                job.provisioner,
                "_resolve_network_tier",
                WorkspaceNetworkUnavailable("no network"),
            ),
            "begun": (job.provisioner, "_create_http", Killed()),
            # The request is written down, and not sent.
            "captured": (job.provisioner, "_set_context_if_generation", Killed()),
            "asked": (job.provisioner._http_client, "post", Killed()),
            "answered": (job.provisioner._http_client, "post", Killed()),
        }[where]
        real = getattr(target, name)

        async def stops(*args, **kwargs):
            if where == "answered":
                await real(*args, **kwargs)
            raise how

        once.setattr(target, name, stops)
        yield


async def _is_cut_off(job, monkeypatch, where):
    with (
        _cut_off(job, monkeypatch, where),
        pytest.raises((Killed, WorkspaceNetworkUnavailable)),
    ):
        await job.start()
    vm = await job.record()
    assert (vm.get("vm_uid"), vm["identity_authenticated"]) == (None, False)
    return vm


@pytest.mark.asyncio
@lanes
@befores
@pytest.mark.parametrize("where", ["network", "begun", "captured"])
async def test_a_try_that_asked_nobody_goes_on(db, monkeypatch, before, where, lane):
    job = await _job(db, monkeypatch, before, lane)
    disk = job.disk_uid
    begun = [await _is_cut_off(job, monkeypatch, where) for _ in range(2)]
    assert not job.requests

    vm = await Dispatcher(monkeypatch, job).passes()

    assert (vm["status"], vm["rootdisk_pvc_uid"]) == ("created", job.disk_uid)
    assert disk in (None, job.disk_uid)
    # PostgreSQL lets no generation go without a proof, and none was needed.
    assert {one["provision_generation"] for one in [*begun, vm]} == {
        vm["provision_generation"]
    }
    assert job.requests == ["POST"]


@pytest.mark.asyncio
@lanes
@pytest.mark.parametrize("where", ["asked", "answered"])
async def test_the_page_says_that_nobody_asks_any_more(db, monkeypatch, where, lane):
    job = await _job(db, monkeypatch, lane=lane)
    await _is_cut_off(job, monkeypatch, where)
    dispatcher = Dispatcher(monkeypatch, job)

    await dispatcher.passes(3, after_s=150)
    assert await job.status() == "created"
    await dispatcher.passes(after_s=200)

    assert await job.status() == "failed"
    assert (
        "SRW asked for the VM and got no answer" in (await job.row())["error_message"]
    )


@pytest.mark.asyncio
@lanes
@befores
@pytest.mark.parametrize("record", ["none", "provisioning", "ssh_unreachable"])
@pytest.mark.parametrize("status", ["created", "failed", "cancelled"])
@THEN
async def test_a_person_goes_on_after_it(
    db, monkeypatch, tmp_path, status, record, before, lane, then
):
    job = await _job(db, monkeypatch, before, lane)
    disk = job.disk_uid
    await _is_cut_off(job, monkeypatch, "begun" if record == "none" else "asked")
    if record == "ssh_unreachable":
        await _write(job, status=record, ssh_probe_error="vm not found")
    assert (await job.record())["status"] == (None if record == "none" else record)
    if status == "cancelled":
        assert await job.cancel() == "cancelled"
        await job.background()
        assert not await job.open_clean_ups()
        assert legacy.failed_job_vm_generation(await job.row()) is None
    elif status == "failed":
        await db.update_job_status(job.owner, status="failed", error_message="lost")

    await _goes_on(job, then, tmp_path, before, disk)


@pytest.mark.asyncio
@THEN
@befores
async def test_a_vm_that_came_up_after_all_goes_first(
    db, monkeypatch, tmp_path, before, then
):
    """It was made, and only the answer was lost with the orchestrator."""
    job = await _job(db, monkeypatch, before)
    disk = job.disk_uid
    await _is_cut_off(job, monkeypatch, "answered")
    made = f"agent-vm-{job.owner}"
    assert ("virtualmachines", made) in job.cluster.objects

    await _goes_on(job, then, tmp_path, before, disk)

    assert "virtualmachines" in job.cluster.deleted


@pytest.mark.asyncio
@pytest.mark.parametrize("again", [False, True])
async def test_a_creation_that_still_goes_on_is_not_taken_for_one(
    db, monkeypatch, tmp_path, again
):
    """Its try began less than the wait ago. ``again``: the first click was long
    ago, and since then another try has begun with the same generation."""
    monkeypatch.setattr(legacy, "LEGACY_VM_ABSENCE_SETTLE_DELAY_SECONDS", 140)
    job = await _job(db, monkeypatch)
    vm = await _is_cut_off(job, monkeypatch, "asked")
    if again:
        key = (job.owner, vm["provision_generation"])
        legacy._first_seen[key] = time.monotonic() - 3600
    asked = list(job.requests)

    _asked_to_wait(await job.resume(tmp_path), "resume")

    assert await job.record() == vm
    assert job.requests == asked
    # The other orchestrator gets its answer.
    assert await job.provisioner._set_context_if_generation(
        "job", job.owner, vm["provision_generation"], {"status": "created"}
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("again", [False, True])
async def test_a_delete_gives_up_a_creation_that_still_goes_on(db, monkeypatch, again):
    """It takes nothing before the request is too old to make a VM."""
    monkeypatch.setattr(legacy, "LEGACY_VM_ABSENCE_SETTLE_DELAY_SECONDS", 140)
    job = await _job(db, monkeypatch)
    vm = await _is_cut_off(job, monkeypatch, "asked")
    generation = vm["provision_generation"]
    if again:
        legacy._first_seen[job.owner, generation] = time.monotonic() - 3600

    for _ in range(2):
        _asked_to_wait(await job.delete(), "delete")
        assert (await job.record())["status"] == "retiring_process_zero"

    # The request arrives now. Its answer does not count any more.
    job.cluster.make_disk(job.owner, generation)
    job.cluster.make_vm(job.owner, generation)
    assert not await job.provisioner._set_context_if_generation(
        "job", job.owner, generation, {"status": "created"}
    )
    monkeypatch.setattr(legacy, "LEGACY_VM_ABSENCE_SETTLE_DELAY_SECONDS", 0)
    _asked_to_wait(await job.delete(), "delete")
    job.cluster.machines_stop()
    await job.controller._reconcile_workspace_cleanup_carriers()

    await _goes_on(job, "delete", None, "nothing", None)
    assert ("virtualmachines", f"agent-vm-{job.owner}") not in job.cluster.objects


@pytest.mark.asyncio
async def test_the_wait_counts_from_the_request(db, monkeypatch):
    """Not from the beginning of the try: something before it took an hour."""
    job = await _job(db, monkeypatch)
    clock = Clock(monkeypatch)
    sent = clock.now + 3600
    read = job.provisioner._resolve_network_tier

    async def slowly(*args, **kwargs):
        clock.now = sent
        return await read(*args, **kwargs)

    monkeypatch.setattr(job.provisioner, "_resolve_network_tier", slowly)

    assert (await _is_cut_off(job, monkeypatch, "asked"))["provisioned_at"] == sent


@pytest.mark.asyncio
async def test_a_try_that_begins_between_the_look_and_the_claim_wins(db, monkeypatch):
    job = await _job(db, monkeypatch)
    vm = await _is_cut_off(job, monkeypatch, "begun")
    claim = db.claim_managed_repository_workspace_retirement

    async def begun_meanwhile(*args, **kwargs):
        await _write(job, status="provisioning", provisioned_at=time.time() + 1)
        return await claim(*args, **kwargs)

    monkeypatch.setattr(
        db, "claim_managed_repository_workspace_retirement", begun_meanwhile
    )

    with pytest.raises(legacy.FailedVMNotSettled):
        await legacy.job_without_failed_vm(
            await job.row(), store=db, vm_provisioner=job.provisioner
        )

    after = await job.record()
    assert after["status"] == "provisioning"
    assert after["provision_generation"] == vm["provision_generation"]
    assert not job.requests


# --- the same for a Session --------------------------------------------------


async def _session_cut_off(db, monkeypatch, where="asked"):
    session, before = await kept._kept_by_the_reaper(db, monkeypatch)
    with _cut_off(session, monkeypatch, where), pytest.raises(Killed):
        await session.opens()
    vm = await session.record()
    assert (vm["status"], vm.get("vm_uid")) == ("provisioning", None)
    return session, before


@pytest.mark.asyncio
@pytest.mark.parametrize("seen", [False, True])
@pytest.mark.parametrize("permanent", [False, True])
async def test_a_session_can_be_ended_and_deleted(db, monkeypatch, permanent, seen):
    session, before = await _session_cut_off(db, monkeypatch)
    if seen:
        await db.execute(
            "UPDATE threads SET metadata=jsonb_set(metadata,'{vm,status}',"
            "'\"ssh_unreachable\"') WHERE id=$1",
            UUID(session.owner),
        )

    await session.ends(permanent=permanent)

    if not permanent:
        session.asleep(await session.record(), before)
        assert session.disk_uid == before["rootdisk_pvc_uid"]


@pytest.mark.asyncio
async def test_a_session_gets_its_next_vm_by_itself(db, monkeypatch):
    session, before = await _session_cut_off(db, monkeypatch)
    await db.execute(
        "UPDATE threads SET status='active',metadata=jsonb_set(metadata,"
        "'{workspace_container}','{\"repo_name\":\"a\"}')"
    )

    session.runs(await session.swept(), before["rootdisk_pvc_uid"])


@pytest.mark.asyncio
async def test_a_session_whose_preparation_goes_on_is_left_alone(db, monkeypatch):
    """The readiness check asks again for this one."""
    session, _before = await _session_cut_off(db, monkeypatch)
    await db.execute(
        "UPDATE threads SET metadata=jsonb_set(metadata,'{vm,preparation_request}',"
        '\'{"image":"x"}\') WHERE id=$1',
        UUID(session.owner),
    )

    thread = await db.get_thread(session.owner)
    assert legacy.legacy_failed_vm_marker_generation(thread) is None


# --- what is stuck today -----------------------------------------------------


async def _left_by_an_older_version(db, monkeypatch, lane, version):
    """Its first VM did not boot and was taken away. The next generation is in the
    record of that VM, which still says ``deleted``, and nobody was asked."""
    job = await _job(db, monkeypatch, "nothing", lane)
    dispatcher = Dispatcher(monkeypatch, job)
    Guest(monkeypatch).says = "silent"
    await _does_not_boot(job, dispatcher)
    old = await job.record()
    if version == "v0.6.1":
        # It wrote neither that the disk is kept nor what was before.
        await db.execute("UPDATE jobs SET context=context #- '{vm,rootdisk}'")
        old = None
    fresh = job.provisioner._fresh_provision_ctx()
    assert await db.merge_vm_context(job.owner, fresh | {"replaced_vm": old})
    vm = await job.record()
    assert (vm["status"], vm["vm_uid"]) == ("deleted", None)
    return job, dispatcher


versions = pytest.mark.parametrize("version", ["v0.6.1", "later"])


@pytest.mark.asyncio
@lanes
@versions
async def test_a_job_that_waits_for_ever_gets_its_vm(db, monkeypatch, version, lane):
    job, dispatcher = await _left_by_an_older_version(db, monkeypatch, lane, version)
    disk, stuck = job.disk_uid, await job.record()

    vm = await dispatcher.passes()

    assert (vm["status"], vm["rootdisk_pvc_uid"]) == ("created", disk)
    assert vm["provision_generation"] == stuck["provision_generation"]


@pytest.mark.asyncio
@lanes
@versions
@pytest.mark.parametrize("status", ["created", "failed", "cancelled"])
@THEN
async def test_a_person_frees_such_a_job(
    db, monkeypatch, tmp_path, status, version, lane, then
):
    job, _dispatcher = await _left_by_an_older_version(db, monkeypatch, lane, version)
    disk = job.disk_uid
    if status == "cancelled":
        assert await job.cancel() == "cancelled"
        await job.background()
        assert job.disk_uid == disk
    elif status == "failed":
        await db.update_job_status(job.owner, status="failed", error_message="lost")

    await _goes_on(job, then, tmp_path, "nothing", disk)


@pytest.mark.asyncio
async def test_a_record_that_takes_no_request_is_reported(db, monkeypatch, caplog):
    job = await _job(db, monkeypatch)
    await db.update_job_status(job.owner, status="failed", error_message="over")

    with caplog.at_level(logging.WARNING):
        assert not await job.start()

    assert "takes no request" in caplog.text and job.owner in caplog.text
    assert not job.requests


# --- a database that was restored --------------------------------------------


@pytest.mark.asyncio
@pytest.mark.parametrize("old_disk", ["gone", "there"])
async def test_a_note_that_the_database_does_not_know(db, monkeypatch, old_disk):
    """The first import failed and was replaced. Then the database was restored to
    a time before that, and the controller still has its note."""
    job = await _job(db, monkeypatch, "a_disk")
    await db.execute(
        "UPDATE jobs SET context=jsonb_set(context,'{last_vm}',context->'last_vm'"
        '||\'{"ssh_verified_at":null,"registered_at":null}\') WHERE id=$1',
        UUID(job.owner),
    )
    backup = (await job.row())["context"]
    job.cluster.import_failed(job.owner)
    first = job.disk_uid
    if old_disk == "gone":
        repaired = job.breaks("vm")
        assert not await job.start()
        repaired()
        assert job.disk_uid not in {None, first}
        job.cluster.volume_is_back(job.owner)
    else:
        with monkeypatch.context() as once:
            once.setattr(
                job.controller,
                "_delete_dv",
                AsyncMock(side_effect=RuntimeError("the controller was stopped")),
            )
            await job.start()
        assert job.disk_uid == first
    disk = job.disk_uid
    assert await job.controller._list_workspace_cleanup_carriers()
    for statement, *values in (
        ("DELETE FROM vm_workspace_cleanup_admissions WHERE owner_id=$1",),
        ("UPDATE jobs SET context=$2::jsonb WHERE id=$1", backup),
    ):
        await _unchecked(db, statement, UUID(job.owner), *values)

    started = bool(await job.start())

    assert started is (old_disk == "gone")
    assert job.disk_uid == disk
    notes = await job.controller._list_workspace_cleanup_carriers()
    assert len(notes) == (old_disk == "there")
