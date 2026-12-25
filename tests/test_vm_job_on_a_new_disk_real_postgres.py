"""A resumed Job whose VM and disk are gone starts on a new disk, and says so.

On real PostgreSQL, with the real end, Resume, dispatcher and ``create_vm``. Only
the answers of the VM controller, the guest and the clock are faked.
"""
# ruff: noqa: F811 -- imported pytest fixtures and their parameter names

from __future__ import annotations

import dataclasses
import functools
import json
from types import SimpleNamespace
from uuid import UUID, uuid4

import httpx
import pytest

from orchestrator.services import (
    job_dispatcher,
    job_workspace_authority,
    snapshot_service,
    vm_provisioning_cleanup,
)
from orchestrator.services import vm_provisioner as vm_provisioner_module
from orchestrator.services.job_vm_final_save import (
    claim_digest,
    free_ended_job_vm,
    writers_digest,
)
from orchestrator.services.job_workspace_restore_record import (
    clear_restore_notice,
    old_files_are_saved,
    pending_notice_fields,
)
from orchestrator.services.vm_idle_access import VMIdleAccessStore
from orchestrator.services.vm_provisioner import VMProvisioner
from orchestrator.services.vm_workspace_recovery_store import (
    VMWorkspaceRecoveryStore,
)
from shared.operator_pause_hold import OPERATOR_PAUSE_HOLD_CONTEXT_KEY
from shared.vm_provisioning_phases import observe_provisioning
from shared.workspace_contract import WORKSPACE_DISPATCH_AUTHORITY_CONTEXT_KEY
from shared.workspace_restore_notice import GIT_NOTICE, SAVED_COPY_NOTICE
from tests import test_job_gets_its_next_vm_real_postgres as next_vm
from tests import test_silent_vm_replaced_real_postgres as silent_vm
from tests.test_job_end_saves_first_real_postgres import _unchecked
from tests.test_job_gets_its_next_vm_real_postgres import (
    _dispatcher_of,
    _has_an_execution,
    _makes_vms,
)
from tests.test_job_vm_final_save_real_postgres import (
    Store,
    _context,
    _ended_job,
    _lease,
    _save,
    _start,
    _ticks,
)
from tests.test_job_vm_never_made_real_postgres import no_wait  # noqa: F401
from tests.test_session_delete_default_installation_real_postgres import KubeVirt
from tests.test_silent_vm_replaced_real_postgres import (
    Clock,
    Dispatcher,
    Guest,
    Reaper,
    _click_resume,
    _dispatch,
    _ends,
    _for,
    _freed,
    _lost,
    _no_worker_has_it,
    _open_admissions,
    _page,
    _settled,
    _silent_job,
    _the_next_vm_is_made,
    _ticks_until,
    _waits_for_its_person,
)
from tests.test_uncharged_vm_job_cancel_real_postgres import _job, _waits
from tests.test_uncharged_vm_job_delete_real_postgres import LANES
from tests.test_vm_lifecycle_cleanup_real_postgres import (
    ControllerFake,
    _claim_runs_out,
    _schema_applied,  # noqa: F401
    _set_vm,
    _waiting_job,
    controller_settings,  # noqa: F401
    db as _db_fixture,
    pg_dsn,  # noqa: F401
    postgres_db_fixture,  # noqa: F401
    profiled_idle_image_policy,  # noqa: F401
)
from tests.test_vm_provisioning_phases import running
from vm_controller import controller as controller_module

db = _db_fixture
RETRY = pytest.mark.parametrize("retry", [False, True], ids=["once", "durable"])
HOW = pytest.mark.parametrize("how", ["failed", "cancelled"])


async def _has_run(db, owner):
    """Its guest answered once, and its files come from a repository."""
    await _unchecked(db, "UPDATE jobs SET repo_name='a-repo' WHERE id=$1", owner)
    await _set_vm(db, owner, ssh_verified_at="2026-12-24T08:00:00+00:00")


async def _ended(db, monkeypatch, tmp_path, lane, how, *, saved=True):
    job = await _job(db, monkeypatch, tmp_path, lane)
    await _has_run(db, job.owner)
    await _has_an_execution(db, job.owner)
    job.store.works = saved
    _is_the_store(monkeypatch, job.store)
    if how == "cancelled":
        await _waits(job, "paused")
        assert await job.cancel() == "cancelled"
    else:
        await job.ends(how)
    await job.minutes(8)
    assert (await job.row())["status"] == how
    assert not job.controller.vm_present
    assert job.controller.disk_present is not saved
    return job


def _is_the_store(monkeypatch, store):
    """Also for the parts that take the one of the application."""
    service = snapshot_service.snapshot_service
    monkeypatch.setattr(service, "keep_archive_of_volume", store.keep_archive_of_volume)


class Next:
    """The passes of the real dispatcher after a Resume."""

    def __init__(self, db, monkeypatch, owner, controller, *, retry):
        monkeypatch.setenv("VM_CREATION_RETRY_ENABLED", str(retry).lower())
        monkeypatch.setattr(job_dispatcher, "time", vm_provisioner_module.time)
        self.db, self.monkeypatch, self.owner = db, monkeypatch, owner
        self.controller, self.retry = controller, retry
        self.clock, self.asked = Clock(monkeypatch), _makes_vms(controller)
        self.dependencies = _dispatcher_of(db, controller)

    async def passes(self, times=1):
        for _ in range(times):
            self.clock.now += 15
            await _dispatch(self.dependencies)
        return await _context(self.db, self.owner)

    async def gets_a_new_disk(self, old):
        vm = (await self.passes(2))["vm"]
        if self.retry:
            assert vm["creation_preflight"]["expected_pvc_uid"] is None
            vm = await _the_next_vm_is_made(self.db, self.monkeypatch, self.owner)
        else:
            assert len(self.asked) == 1
        assert vm["status"] == "created" and vm["vm_uid"]
        assert vm["rootdisk_pvc_uid"] not in {None, old}
        return vm["rootdisk_pvc_uid"]

    async def gets_the_disk(self, old):
        """The same one, so nothing is lost and nothing is said."""
        vm = (await self.passes(2))["vm"]
        if self.retry:
            assert vm["creation_preflight"]["expected_pvc_uid"] == old
        else:
            assert (vm["status"], vm["rootdisk_pvc_uid"]) == ("created", old)
        context = await self.passes(2)
        assert _told(context) is None and "workspace_restore" not in context


def _told(context):
    said = pending_notice_fields(context).get("workspace_notice")
    # The page says the same about the copy.
    assert old_files_are_saved(context) is bool(said and SAVED_COPY_NOTICE in said)
    return said


def _named(caplog):
    """What the log says of a disk that does not go."""
    said = [record.getMessage() for record in caplog.records]
    return [line for line in said if "is still there" in line]


async def _was_saved_once(db, owner):
    """The Job ended, was resumed before its VM was deleted, and worked on in it."""
    at = "2026-12-01T08:00:00+00:00"
    snapshot = {"status": "available", "source_type": "vm", "created_at": at}
    await _set_vm(db, owner, final_save={"saved_at": at, "claim": "the one before"})
    await _unchecked(
        db,
        "UPDATE jobs SET context=context||jsonb_build_object('snapshot',$2::jsonb) "
        "WHERE id=$1",
        owner,
        json.dumps(snapshot),
    )


async def _is_claimed(db, owner):
    """An executor of either lane has taken it."""
    await _unchecked(
        db,
        "UPDATE jobs SET context=context||jsonb_build_object($2::text,"
        "jsonb_build_object('version',1)) WHERE id=$1",
        owner,
        WORKSPACE_DISPATCH_AUTHORITY_CONTEXT_KEY,
    )


async def _made_without_a_durable_creation(db, owner):
    """Its VM is one of an installation that has these turned off."""
    async with db.acquire() as conn, conn.transaction():
        await conn.execute("SET LOCAL session_replication_role=replica")
        for table in ("vm_creation_retries", "vm_job_creation_owners"):
            await conn.execute(f"DELETE FROM {table} WHERE job_id=$1", owner)
        await conn.execute(
            "UPDATE jobs SET context=context #- '{vm,creation_request_id}' "
            "#- '{vm,creation_preflight}' WHERE id=$1",
            owner,
        )


async def _child_in_its_vm(db, owner, status):
    return await db.fetchval(
        "INSERT INTO jobs(description,status,execution_lane,parent_job_id,context,"
        "config_override,repo_name) SELECT 'child',$2,execution_lane,id,"
        "context - ARRAY(SELECT key FROM jsonb_object_keys(context) key "
        "WHERE key<>'_workspace_contract') || "
        "'{\"inherits_parent_workspace\":true}',config_override,repo_name FROM jobs "
        "WHERE id=$1 RETURNING id",
        owner,
        status,
    )


@pytest.mark.asyncio
@LANES
@HOW
@RETRY
async def test_after_the_end_it_starts_on_a_new_disk_and_says_so(
    db, monkeypatch, tmp_path, lane, how, retry
):
    job = await _ended(db, monkeypatch, tmp_path, lane, how)
    old = job.controller.identity["pvc_uid"]
    await _click_resume(db, tmp_path, job.owner)
    start = Next(db, monkeypatch, job.owner, job.controller, retry=retry)

    disk = await start.gets_a_new_disk(old)

    context = await start.passes()
    assert _told(context) == GIT_NOTICE + SAVED_COPY_NOTICE
    restore = context["workspace_restore"]
    assert (restore["source"], restore["disk"]) == ("git", disk)
    assert context["snapshot"]["created_at"] < restore["restored_at"]
    # Once: the agent took it, and the VM is still the same.
    assert await clear_restore_notice(
        db, job_id=str(job.owner), notice_id=restore["notice_id"]
    )
    context = await start.passes(3)
    assert pending_notice_fields(context) == {} and old_files_are_saved(context)
    assert context["workspace_restore"] == restore | {"notice_pending": False}
    # The next save leaves the copy of that disk where it is.
    await _set_vm(db, job.owner, ssh_host="10.42.0.92", ssh_port=22)
    assert await _save(db, job.owner, job.controller, job.store)
    context = await _context(db, job.owner)
    assert context["snapshot"]["created_at"] > restore["restored_at"]
    assert old_files_are_saved(context) and set(job.store.kept) == {(old, 1)}
    # It goes when the period of the Job's snapshots is over.
    await _unchecked(
        db,
        "UPDATE jobs SET context=jsonb_set(context,'{snapshot,status}',"
        "'\"gc_deleted\"') WHERE id=$1",
        job.owner,
    )
    assert not old_files_are_saved(await _context(db, job.owner))


@pytest.mark.asyncio
@pytest.mark.parametrize("status", ["waiting_for_reply", "completed"])
@pytest.mark.parametrize("keeps", [True, False])
async def test_a_job_whose_disk_goes_with_its_vm_is_promised_only_a_copy_that_stays(
    db, monkeypatch, tmp_path, status, keeps
):
    owner, identity, controller = await _ended_job(db, status)
    controller.owns_disk = True
    await _has_run(db, owner)
    _manager, reconciler, store = _start(db, controller)
    _is_the_store(monkeypatch, store)
    await _ticks(db, owner, reconciler, 4)
    assert not controller.vm_present and not controller.disk_present
    await _unchecked(
        db,
        "UPDATE jobs SET status='paused',freeze_data=NULL,assigned_agent_id=NULL "
        "WHERE id=$1",
        owner,
    )
    await _click_resume(db, tmp_path, owner)
    store.keeps, store.kept = keeps, []

    context = await Next(db, monkeypatch, owner, controller, retry=False).passes(3)

    assert context["vm"]["rootdisk_pvc_uid"] not in {None, identity["pvc_uid"]}
    assert _told(context) == GIT_NOTICE + SAVED_COPY_NOTICE * keeps
    assert {pvc_uid for pvc_uid, _saves in store.kept} == (
        {identity["pvc_uid"]} if keeps else set()
    )


@pytest.mark.asyncio
@LANES
@HOW
@RETRY
async def test_a_disk_that_was_kept_comes_back_without_a_word(
    db, monkeypatch, tmp_path, lane, how, retry
):
    """Five times its files could not be saved."""
    job = await _ended(db, monkeypatch, tmp_path, lane, how, saved=False)
    old = job.controller.identity["pvc_uid"]
    await _click_resume(db, tmp_path, job.owner)
    start = Next(db, monkeypatch, job.owner, job.controller, retry=retry)

    await start.gets_the_disk(old)


@pytest.mark.asyncio
@LANES
async def test_a_kept_disk_whose_record_does_not_say_so_is_not_taken_for_gone(
    db, monkeypatch, tmp_path, lane
):
    """Only a VM that owned its disk takes it along, and its record names that one."""
    job = await _ended(db, monkeypatch, tmp_path, lane, "failed", saved=False)
    old = job.controller.identity["pvc_uid"]
    await _set_vm(db, job.owner, rootdisk=None)
    await _click_resume(db, tmp_path, job.owner)
    start = Next(db, monkeypatch, job.owner, job.controller, retry=True)

    await start.gets_the_disk(old)


@pytest.mark.asyncio
@LANES
@HOW
@RETRY
@pytest.mark.parametrize("lost", [False, True], ids=["kept", "lost"])
async def test_after_an_end_while_its_vm_was_replaced(
    db, monkeypatch, tmp_path, lane, how, retry, lost
):
    """The files of the disk that was lost with that VM were not saved."""
    if lost:
        owner, controller, dispatcher = await _lost(db, monkeypatch, lane)
    else:
        owner, controller, _guest, dispatcher = await _silent_job(db, monkeypatch, lane)
    await _has_run(db, owner)
    old = controller.identity["pvc_uid"]
    await _no_worker_has_it(db, owner)
    await _ends(db, owner, how)
    await _ticks_until(
        _settled(db, owner), dispatcher, Reaper(db, dispatcher.clock, controller)
    )
    await _click_resume(db, tmp_path, owner)
    start = Next(db, monkeypatch, owner, controller, retry=retry)

    if not lost:
        await start.gets_the_disk(old)
        return
    await start.gets_a_new_disk(old)
    assert _told(await start.passes()) == GIT_NOTICE


@pytest.mark.asyncio
@LANES
@RETRY
async def test_a_job_that_waited_when_its_disk_was_lost(
    db, monkeypatch, tmp_path, lane, retry
):
    owner, controller, dispatcher = await _lost(db, monkeypatch, lane)
    await _has_run(db, owner)
    await _was_saved_once(db, owner)
    old = controller.identity["pvc_uid"]
    await dispatcher.tick()
    page = await _page(db, owner)
    assert page == vm_provisioning_cleanup.VM_WITHOUT_DISK_IS_REPLACED
    await _ticks_until(_freed(db, owner), dispatcher)
    await _click_resume(db, tmp_path, owner)
    start = Next(db, monkeypatch, owner, controller, retry=retry)

    await start.gets_a_new_disk(old)

    # That archive has nothing of what was done under the last claim.
    assert _told(await start.passes()) == GIT_NOTICE


async def _its_next_vm_is_never_reached(
    db, monkeypatch, tmp_path, lane="pinned", *, turned_off=False
):
    """The VM of a Job was silent. The next one came up on its disk, its machine was
    seen on a node, and then its guest did not answer.
    ``turned_off``: the first VM was a durable creation, and the administrator has
    turned these off since. Then the next one is made only after a Resume."""
    owner, controller, _guest, dispatcher = await _silent_job(db, monkeypatch, lane)
    await _has_run(db, owner)
    if not turned_off:
        await _made_without_a_durable_creation(db, owner)
    await _ticks_until(_freed(db, owner), dispatcher)
    if turned_off:
        await _click_resume(db, tmp_path, owner)
    start = Next(db, monkeypatch, owner, controller, retry=False)
    await start.gets_the_disk(controller.identity["pvc_uid"])
    await controller.query_status(str(owner))
    second = (await _context(db, owner))["vm"]
    assert not second["ssh_verified_at"]
    named = {key: second[key] for key in next_vm.NAMED}
    seen = running(owner_id=str(owner), vmi_uid=controller.vmi_uid, **named)
    provisioning = observe_provisioning(None, seen, now=100)
    await _set_vm(
        db, owner, provisioning=provisioning, provisioning_attention_reason=None
    )
    return owner, controller, second, Dispatcher(db, start.clock, owner, controller)


async def _goes_on_without_its_files(
    db, monkeypatch, tmp_path, owner, controller, *, saved=False
):
    await _waits_for_its_person(db, owner)
    old = controller.identity["pvc_uid"]
    await _click_resume(db, tmp_path, owner)
    start = Next(db, monkeypatch, owner, controller, retry=False)
    await start.gets_a_new_disk(old)
    assert _told(await start.passes()) == GIT_NOTICE + SAVED_COPY_NOTICE * saved


@pytest.mark.asyncio
@LANES
@pytest.mark.parametrize("turned_off", [False, True], ids=["once", "turned_off"])
async def test_the_files_of_an_earlier_vm_on_the_same_disk_are_missing_too(
    db, monkeypatch, tmp_path, lane, turned_off
):
    """Nobody worked in the VM that was lost with that disk, but the one before it ran
    there. So the Job waits for a person."""
    owner, controller, second, dispatcher = await _its_next_vm_is_never_reached(
        db, monkeypatch, tmp_path, lane, turned_off=turned_off
    )
    assert await _page(db, owner) == vm_provisioning_cleanup.VM_IS_REPLACED
    controller.vm_present = controller.disk_present = False

    await _for(90, dispatcher)

    assert await _open_admissions(db, owner)
    assert (await _context(db, owner))["vm"]["vm_uid"] == second["vm_uid"]
    # Not proven yet, but the controller does not find the disk any more.
    page = await _page(db, owner)
    assert page == vm_provisioning_cleanup.VM_WITHOUT_DISK_IS_REPLACED
    await _ticks_until(_freed(db, owner), dispatcher)
    await _goes_on_without_its_files(db, monkeypatch, tmp_path, owner, controller)


@pytest.mark.asyncio
@pytest.mark.parametrize("who", ["nobody", "ide", "deleted_scholar"])
async def test_a_job_that_no_agent_took_waits_only_for_files_of_somebody(
    db, monkeypatch, tmp_path, who
):
    """Its first VM got ready and was silent before an agent came, the next one was
    never reached, and then the disk of both was gone."""
    report = silent_vm._report

    async def after_an_editor(db, owner, lane):
        access = VMIdleAccessStore(db)
        tab = {"owner_kind": "job", "owner_id": str(owner), "kind": "ide"}
        tab["user_id"] = str(uuid4())
        lease = await access.request(**tab)
        assert lease and await access.close_for_user(str(lease["id"]), **tab)
        await report(db, owner, lane)

    if who == "ide":
        monkeypatch.setattr(silent_vm, "_report", after_an_editor)
    owner, controller, _second, dispatcher = await _its_next_vm_is_never_reached(
        db, monkeypatch, tmp_path
    )
    kept = {"scholar_completed": True} if who == "deleted_scholar" else {}
    await _unchecked(
        db,
        "UPDATE jobs SET context=(context-$2::text)||$3::jsonb WHERE id=$1",
        owner,
        WORKSPACE_DISPATCH_AUTHORITY_CONTEXT_KEY,
        json.dumps(kept),
    )
    controller.vm_present = controller.disk_present = False

    await _ticks_until(_freed(db, owner), dispatcher)

    if who != "nobody":
        await _goes_on_without_its_files(db, monkeypatch, tmp_path, owner, controller)
        return
    assert OPERATOR_PAUSE_HOLD_CONTEXT_KEY not in await _context(db, owner)
    start = Next(db, monkeypatch, owner, controller, retry=False)
    await start.gets_a_new_disk(controller.identity["pvc_uid"])
    assert _told(await start.passes(2)) is None


@pytest.mark.asyncio
@pytest.mark.parametrize("answer", ["timeout", "error", "unsigned"])
async def test_a_disk_is_not_gone_because_nobody_says_where_it_is(
    db, monkeypatch, tmp_path, answer
):
    """The controller said once that it is not there. Then it gives no signed answer
    for an hour, and the time alone proves nothing."""
    owner, controller, _second, dispatcher = await _its_next_vm_is_never_reached(
        db, monkeypatch, tmp_path
    )
    controller.vm_present = controller.disk_present = False
    await _for(90, dispatcher)
    asked = []

    def answers(request):
        asked.append(request)
        if answer == "timeout":
            raise httpx.ReadTimeout("no answer", request=request)
        gone = ("rootdisk_identity_known", "runtime_absence_known")
        gone += ("vmi_absent", "launcher_absent")
        told = {"job_id": str(owner), "status": "not_found"} | dict.fromkeys(gone, True)
        return httpx.Response(503 if answer == "error" else 200, json=told)

    with monkeypatch.context() as patch:
        real = functools.partial(VMProvisioner._query_http, controller)
        patch.setattr(controller, "_query_http", real)
        client = httpx.AsyncClient(
            transport=httpx.MockTransport(answers), base_url="http://controller.test"
        )
        patch.setattr(controller, "_http_client", client)
        await _for(3600, dispatcher)
        assert asked and await _open_admissions(db, owner)
        vm = (await _context(db, owner))["vm"]
        assert vm["retirement_cleanup_pending"] is True
        assert vm["status"] != "deleted" and vm.get("rootdisk") != "gone"
        assert (await db.get_job(str(owner)))["status"] == "paused"

    await _ticks_until(_freed(db, owner), dispatcher)
    await _goes_on_without_its_files(db, monkeypatch, tmp_path, owner, controller)


@pytest.mark.asyncio
@LANES
async def test_a_disk_that_no_vm_ran_on_is_replaced_without_a_word(
    db, monkeypatch, lane
):
    """The first VM of a Job was on a node and never reached. Then it was deleted, and
    its disk went too."""
    job = await next_vm._job(db, monkeypatch, "nothing", lane)
    put = job.cluster.put

    def on_a_node(kind, name, **kwargs):
        made = put(kind, name, **kwargs)
        if kind == "pod":
            made["spec"]["nodeName"] = "node-a"
        return made

    monkeypatch.setattr(job.cluster, "put", on_a_node)
    monkeypatch.setattr(
        job.cluster, "read_node", lambda name: KubeVirt.NODE, raising=False
    )
    owner = UUID(job.owner)
    await _unchecked(db, "UPDATE jobs SET repo_name='a-repo' WHERE id=$1", owner)
    await _has_an_execution(db, owner)
    Guest(monkeypatch).says = "silent"
    dispatcher = next_vm.Dispatcher(monkeypatch, job)
    first = await next_vm._is_taken_away(job, dispatcher)
    job.cluster.machines_stop()
    for key in [key for key in job.cluster.objects if key[1].endswith("-rootdisk")]:
        del job.cluster.objects[key]

    waits = await dispatcher.passes(after_s=100)
    assert waits["retirement_cleanup_pending"] is True
    assert waits["stop_without_guest"]["node"]["name"] == "node-a"

    freed = await dispatcher.passes(after_s=400)

    assert (freed["status"], freed["rootdisk"]) == ("deleted", None)
    assert freed["retirement_cleanup_pending"] is False
    vm = await dispatcher.passes()
    assert vm["status"] == "created" and vm["vm_uid"] not in {None, first["vm_uid"]}
    assert vm["rootdisk_pvc_uid"] not in {None, first["rootdisk_pvc_uid"]}
    await dispatcher.passes(2)
    context = await job.context()
    assert _told(context) is None and OPERATOR_PAUSE_HOLD_CONTEXT_KEY not in context


@pytest.mark.asyncio
async def test_a_copy_of_the_files_of_an_earlier_vm_is_named(db, monkeypatch, tmp_path):
    """They were saved, and nobody has worked in the VM that was lost."""
    store = Store(db)
    _is_the_store(monkeypatch, store)
    owner, controller, second, dispatcher = await _its_next_vm_is_never_reached(
        db, monkeypatch, tmp_path
    )
    await _was_saved_once(db, owner)
    context = await _context(db, owner)
    done = {"claim": claim_digest(context), "others": writers_digest({})}
    before = second["replaced_vm"] | {"final_save": context["vm"]["final_save"] | done}
    await _set_vm(db, owner, final_save=None, replaced_vm=before)
    await _unchecked(
        db,
        "UPDATE jobs SET context=jsonb_set(context,'{snapshot,checksum_sha256}',"
        "'\"of the archive\"') WHERE id=$1",
        owner,
    )
    controller.vm_present = controller.disk_present = False
    await _ticks_until(_freed(db, owner), dispatcher)

    await _goes_on_without_its_files(
        db, monkeypatch, tmp_path, owner, controller, saved=True
    )

    assert {pvc_uid for pvc_uid, _saves in store.kept} == {second["rootdisk_pvc_uid"]}


@pytest.mark.asyncio
@LANES
async def test_a_child_is_told_only_of_a_disk_that_it_worked_on(
    db, monkeypatch, tmp_path, lane
):
    """It works in the VM of its parent, which has got a new disk before."""
    job = await _ended(db, monkeypatch, tmp_path, lane, "failed")
    await _click_resume(db, tmp_path, job.owner)
    start = Next(db, monkeypatch, job.owner, job.controller, retry=False)
    await start.gets_a_new_disk(job.controller.identity["pvc_uid"])
    await _set_vm(
        db, job.owner, status="ready", ssh_verified_at="2026-12-25T08:00:00+00:00"
    )
    await _unchecked(db, "UPDATE jobs SET status='waiting' WHERE id=$1", job.owner)
    child = await _child_in_its_vm(db, job.owner, "created")

    async def prepares(row):
        return await job_workspace_authority.prepare_job_workspace_runtime(
            row, dependencies=authority
        )

    async def inherits(row):
        return await job_workspace_authority.resolve_subjob_inherited_workspace(
            row, dependencies=authority
        )

    authority = SimpleNamespace(
        store=db,
        workspace_provisioner=object(),
        logger=job_dispatcher.logger,
        resolve_inherited_workspace=inherits,
    )
    start.dependencies = dataclasses.replace(
        start.dependencies, prepare_job_workspace_runtime=prepares
    )

    async def hears():
        await start.passes(2)
        return _told(await _context(db, child))

    disk = job.controller.identity["pvc_uid"]
    assert await hears() is None
    assert (await _context(db, child))["workspace_restore"]["disk"] == disk
    await _unchecked(db, "UPDATE jobs SET status='paused' WHERE id=$1", child)
    assert await hears() is None

    # The VM of its parent is replaced meanwhile, and the disk is lost.
    await _is_claimed(db, child)
    before = (await _context(db, job.owner))["vm"]
    await _set_vm(
        db,
        job.owner,
        vm_uid=str(uuid4()),
        rootdisk_pvc_uid=str(uuid4()),
        replaced_vm=before,
    )
    assert await hears() == GIT_NOTICE


@pytest.mark.asyncio
@LANES
@pytest.mark.parametrize("then", ["waits", "failed"])
@pytest.mark.parametrize("who", ["no_vm", "nobody", "agent", "scholar", "person"])
async def test_a_disk_that_went_with_its_vm_before_durable_creations_were_on(
    db, monkeypatch, tmp_path, lane, then, who
):
    """On a default installation the VM was replaced, and its disk went with it.
    Then the administrator turned on persistent disks and durable creations. Files are
    lost only when somebody worked in that VM: ``who``. On the pinned lane a Job
    ``waits`` as ``created`` again after its scholar."""
    job = await next_vm._job(db, monkeypatch, next_vm.GOES, lane)
    owner = UUID(job.owner)
    await _unchecked(db, "UPDATE jobs SET repo_name='a-repo' WHERE id=$1", owner)
    await _has_an_execution(db, owner)
    Guest(monkeypatch).says = "silent"
    dispatcher = next_vm.Dispatcher(monkeypatch, job)
    ran = {"ssh_verified_at": "2026-12-24T08:00:00+00:00"} if who != "no_vm" else {}
    first = await next_vm._does_not_boot(job, dispatcher, None, **ran)
    old, record = first["rootdisk_pvc_uid"], await job.record()
    assert (record["rootdisk"], record["rootdisk_goes_with_vm"]) == (None, old)
    monkeypatch.setattr(controller_module, "VM_PERSISTENT_ROOTDISK", True)
    monkeypatch.setenv("VM_PERSISTENT_ROOTDISK", "true")
    monkeypatch.setenv("VM_CREATION_RETRY_ENABLED", "true")
    if who == "agent":
        await _is_claimed(db, owner)
    if who == "scholar":
        child = await _child_in_its_vm(db, owner, "completed")
        await _is_claimed(db, child)
    if who == "person":
        vm = {"generation": first["provision_generation"], "vm_uid": first["vm_uid"]}
        await _lease(db, owner, vm)
    if then != "waits":
        await db.update_job_status(job.owner, status="failed", error_message="lost")
        assert await job.resume(tmp_path) == (200, "queued")

    asked = (await dispatcher.passes())["creation_preflight"]

    assert asked["expected_pvc_uid"] is None
    vm = await _the_next_vm_is_made(db, monkeypatch, owner)
    assert vm["rootdisk_pvc_uid"] not in {None, old}
    await dispatcher.passes()
    told = None if who in {"no_vm", "nobody"} else GIT_NOTICE
    assert _told(await job.context()) == told
    await dispatcher.passes(2)
    assert _told(await job.context()) == told


@pytest.mark.asyncio
@LANES
@RETRY
@pytest.mark.parametrize("lasts_s", [30, 4000], ids=["seconds", "over_an_hour"])
async def test_the_next_vm_waits_until_the_disk_of_the_last_one_is_gone(
    db, monkeypatch, caplog, lane, retry, lasts_s
):
    """On a default installation Kubernetes deletes the disk a little after its VM.
    A VM asked for in between finds the name taken, and then only a person helps.
    ``durable``: the administrator has turned that and persistent disks on since."""
    job = await next_vm._job(db, monkeypatch, next_vm.GOES, lane)
    await _has_an_execution(db, UUID(job.owner))
    Guest(monkeypatch).says = "silent"
    dispatcher = next_vm.Dispatcher(monkeypatch, job)
    first = await next_vm._is_taken_away(job, dispatcher)
    if retry:
        monkeypatch.setattr(controller_module, "VM_PERSISTENT_ROOTDISK", True)
        monkeypatch.setenv("VM_PERSISTENT_ROOTDISK", "true")
        monkeypatch.setenv("VM_CREATION_RETRY_ENABLED", "true")
    disk = ("pvc", f"agent-vm-{job.owner}-rootdisk")
    going = job.cluster.objects[disk]
    job.cluster.machines_stop()
    job.cluster.objects[disk] = going

    for after_s in (100, lasts_s, 60):
        vm = await dispatcher.passes(after_s=after_s)
        assert vm["vm_uid"] == first["vm_uid"]
        assert vm["retirement_cleanup_pending"] is True and vm["disk_stays"]
    assert job.requests.count("POST") == 1
    assert len(_named(caplog)) == (lasts_s > 3600)

    del job.cluster.objects[disk]
    freed = await dispatcher.passes(after_s=60)
    assert (freed["status"], freed["rootdisk"]) == ("deleted", None)
    assert not freed["retirement_cleanup_pending"] and not freed["disk_stays"]
    vm = await dispatcher.passes()
    if retry:
        assert vm["creation_preflight"]["expected_pvc_uid"] is None
        vm = await _the_next_vm_is_made(db, monkeypatch, UUID(job.owner))
    assert vm["status"] == "created" and vm["vm_uid"] not in {None, first["vm_uid"]}
    assert vm["rootdisk_pvc_uid"] not in {None, first["rootdisk_pvc_uid"]}


@pytest.mark.asyncio
@pytest.mark.parametrize("terminating", [0, 1])
async def test_the_vm_of_a_waiting_job_is_not_done_before_its_disk(
    db, caplog, terminating
):
    owner, _route, identity = await _waiting_job(db)
    controller = ControllerFake(identity, terminating=terminating)
    controller.owns_disk, controller.disk_lingers = True, 10**6
    _manager, reconciler, _store = _start(db, controller)

    for _ in range(3):
        await reconciler.tick()
        await _claim_runs_out(db, owner)

    assert controller.deletes == [{"purge_disk": False}]
    vm = (await _context(db, owner))["vm"]
    assert vm["status"] == "retiring_process_zero" and vm.get("rootdisk") is None
    assert await _open_admissions(db, owner)
    assert not _named(caplog)
    await _set_vm(db, owner, disk_stays=vm["disk_stays"] | {"since": 0})
    for _ in range(2):
        await reconciler.tick()
    [line] = _named(caplog)
    assert f"agent-vm-{owner}-rootdisk" in line

    controller.disk_lingers = 0
    await reconciler.tick()

    vm = (await _context(db, owner))["vm"]
    assert (vm["status"], vm["rootdisk"]) == ("deleted", None)
    assert not await _open_admissions(db, owner)


@pytest.mark.asyncio
@pytest.mark.parametrize("by_person", [False, True], ids=["background", "delete"])
async def test_the_vm_of_an_ended_job_is_not_done_before_its_disk(
    db, caplog, by_person
):
    """Only a Resume needs the name of the disk, so a Delete of the Job goes on."""
    owner, _identity, controller = await _ended_job(db)
    controller.owns_disk, controller.disk_lingers = True, 10**6
    manager, _reconciler, store = _start(db, controller)
    [inst] = await manager.list_instances()
    assert await _save(db, owner, controller, store)
    assert await manager.give_up(inst, 0) is False
    assert not controller.vm_present

    async def frees():
        return await free_ended_job_vm(
            db,
            VMWorkspaceRecoveryStore(db),
            controller,
            job_id=str(owner),
            identity=await controller.capture_vm_teardown_identity(str(owner)),
            by_person=by_person,
        )

    freed = await frees()
    if not by_person:
        assert freed.disposition == "disk_stays"
        assert await _open_admissions(db, owner)
        text = await vm_provisioning_cleanup.open_cleanup_text(db, str(owner))
        assert text == vm_provisioning_cleanup.VM_DISK_STAYS
        noted = (await _context(db, owner))["vm"]["disk_stays"]
        assert not _named(caplog)
        await _set_vm(db, owner, disk_stays=noted | {"since": 0})
        assert {(await frees()).disposition for _ in range(2)} == {"disk_stays"}
        [line] = _named(caplog)
        assert f"agent-vm-{owner}-rootdisk" in line
        controller.disk_lingers = 0
        freed = await frees()

    assert (freed.disposition, freed.disk_kept) == ("completed", False)
    vm = (await _context(db, owner))["vm"]
    assert (vm["status"], vm["rootdisk"]) == ("deleted", None)
    assert not await _open_admissions(db, owner)


@pytest.mark.asyncio
@RETRY
@pytest.mark.parametrize("why", ["no_repository", "never_ran"])
async def test_nothing_is_said_where_nothing_was_rebuilt(
    db, monkeypatch, tmp_path, why, retry
):
    job = await _ended(db, monkeypatch, tmp_path, "pinned", "failed")
    old = job.controller.identity["pvc_uid"]
    if why == "no_repository":
        await _unchecked(db, "UPDATE jobs SET repo_name=NULL WHERE id=$1", job.owner)
    else:
        await _set_vm(db, job.owner, ssh_verified_at=None, ssh_ready_source=None)
    await _click_resume(db, tmp_path, job.owner)
    start = Next(db, monkeypatch, job.owner, job.controller, retry=retry)

    await start.gets_a_new_disk(old)

    assert "workspace_restore" not in await start.passes(2)


@pytest.mark.asyncio
@LANES
async def test_a_disk_that_nothing_proves_is_named_after_a_while(
    db, monkeypatch, tmp_path, caplog, lane
):
    """Each pass is refused, and before nobody learned of it."""
    job = await _ended(db, monkeypatch, tmp_path, lane, "failed")
    old, owner = job.controller.identity["pvc_uid"], str(job.owner)
    cleanup = "UPDATE vm_workspace_cleanup_admissions SET outcome=$2 WHERE owner_id=$1"
    await _unchecked(db, cleanup, job.owner, "identity_superseded")
    await _click_resume(db, tmp_path, job.owner)
    start = Next(db, monkeypatch, job.owner, job.controller, retry=True)

    def said():
        return [
            record
            for record in caplog.records
            if record.levelname == "WARNING"
            and f"agent-vm-{owner}-rootdisk" in str(record.args) + record.getMessage()
        ]

    async def page():
        return (await db.get_job(owner))["error_message"] or None

    assert "vm" not in await start.passes(3)
    # What the page says until an agent takes a resumed Job: how it ended before.
    assert await page() == "it failed" and not said()

    for _ in range(2):
        await _unchecked(
            db,
            "UPDATE jobs SET updated_at=now()-interval '11 minutes' WHERE id=$1",
            job.owner,
        )
        assert "vm" not in await start.passes(3)
    assert await page() == vm_provisioning_cleanup.VM_DISK_IS_UNPROVEN
    assert len(said()) == 1

    # The operator has made it right.
    await _unchecked(db, cleanup, job.owner, "completed")
    await start.gets_a_new_disk(old)
    assert await page() is None and len(said()) == 1
