"""Whose disk it is that a Job's VM is on, where disks outlive their VMs and not.

A disk is the Job's own when one of its creations has made it, or when a VM of it has
run on it. One that somebody put there under its name is not, and no Delete and no
Cancel takes it. Without persistent disks (the chart's default) every VM has a disk of
its own, which goes with it, and only while the VM is there can the controller say who
made that one.

Durable creation is off. Real: PostgreSQL, the controls of a Job, the orchestrator and
the controller, signed answers included. Faked: the Kubernetes API.
"""
# ruff: noqa: F811 -- imported pytest fixtures and their parameter names

from __future__ import annotations

import json
import logging
from unittest.mock import AsyncMock
from uuid import UUID, uuid4

import pytest
from kubernetes.client.exceptions import ApiException

from orchestrator.security.vm_guest import VmGuestIdentity
from orchestrator.services import job_vm_final_save
from orchestrator.services import vm_provisioner as vm_module
from orchestrator.services.job_vm_without_charge import JobVMWithoutCharge
from orchestrator.services.lifecycle.reconciler import InstanceLifecycleReconciler
from orchestrator.services.lifecycle.vm_manager import VMInstanceManager
from orchestrator.services.vm_guest_events import record_register
from orchestrator.services.vm_rootdisk_use import ROOTDISK_FOUND_KEY, names_the_disk
from orchestrator.services.vm_workspace_recovery_store import VMWorkspaceRecoveryStore
from tests import test_job_vm_never_made_real_postgres as never_made
from tests.test_job_end_saves_first_real_postgres import _long_ago, _minutes_pass
from tests.test_session_delete_default_installation_real_postgres import KubeVirt
from tests.test_session_delete_leaves_a_found_disk_real_postgres import (
    _with_a_found_disk,
)
from tests.test_uncharged_vm_job_delete_real_postgres import DELETED, LANES, Waiting
from tests.test_used_vm_disk_not_replaced_real_postgres import Cluster
from tests.test_vm_lifecycle_cleanup_real_postgres import (
    _schema_applied,  # noqa: F401
    controller_settings,  # noqa: F401
    db,  # noqa: F401
    pg_dsn,  # noqa: F401
    postgres_db_fixture,  # noqa: F401
    profiled_idle_image_policy,  # noqa: F401
)
from tests.test_vm_workspace_recovery_real_postgres import (
    checkpoint_row_counts,
    prepare_checkpoint_rows,
)
from vm_controller import controller as controller_module

no_wait = never_made.no_wait
SETTLE_S = vm_module.STOP_WITHOUT_GUEST_SETTLE_S
VM = "virtualmachines"
NOT_KNOWN = (503, "vm_check_failed")
INSTALLATION = pytest.mark.parametrize(
    "lasting", [True, False], ids=["lasting_disks", "default"]
)


class Nodes(KubeVirt):
    """The namespace, where every VM has a machine on a node."""

    @staticmethod
    def _is_owned(claim, uid):
        claim["metadata"]["ownerReferences"] = [
            {
                "apiVersion": "cdi.kubevirt.io/v1beta1",
                "kind": "DataVolume",
                "name": claim["metadata"]["name"],
                "uid": uid,
                "controller": True,
            }
        ]
        return claim

    def make_claim(self, volume):
        return self._is_owned(super().make_claim(volume), volume["metadata"]["uid"])

    def _list(self, kind):
        answer = {"metadata": {"resourceVersion": "1"}, **super()._list(kind)}
        for item in answer["items"]:
            item["metadata"].setdefault("namespace", controller_module.VM_NAMESPACE)
        return answer

    def list_namespaced_custom_object(self, *, plural, **_kwargs):
        return self._list(plural)

    def create_namespaced_custom_object(self, *, plural, body, **kwargs):
        for (kind, _name), claim in self.objects.items():
            if kind == "pvc" and "ownerReferences" not in claim["metadata"]:
                self._is_owned(claim, None)  # CDI is about to take it over.
        if plural != VM or body["spec"].get("dataVolumeTemplates"):
            return super().create_namespaced_custom_object(
                plural=plural, body=body, **kwargs
            )
        vm = Cluster.create_namespaced_custom_object(
            self, plural=plural, body=body, **kwargs
        )
        name = vm["metadata"]["name"]
        machine = self.put(
            "virtualmachineinstances",
            name,
            owned_by=("VirtualMachine", vm["metadata"]["uid"]),
        )
        launcher = self.put(
            "pod",
            "virt-launcher-" + name,
            owned_by=("VirtualMachineInstance", machine["metadata"]["uid"]),
        )
        launcher["spec"]["nodeName"] = "node-a"
        return vm


class OnNodes(Waiting):
    """A Job, what a person does with it, and what an administrator does."""

    lasting = True

    @property
    def claim(self):
        return f"agent-vm-{self.owner}-rootdisk"

    @property
    def vm_there(self):
        return (VM, f"agent-vm-{self.owner}") in self.cluster.objects

    def the_guest(self, *, answers):
        self.monkeypatch.setattr(
            vm_module,
            "retire_managed_repository_processes",
            AsyncMock(return_value=answers),
        )

    def files_are_put_there(self):
        """Somebody applies a claim with files, without its DataVolume."""
        volume = self.cluster.put(
            "datavolumes", self.claim, owner=self.owner, generation=str(uuid4())
        )
        self.cluster.make_claim(volume)["status"]["phase"] = "Bound"
        del self.cluster.put_claim_back(self.owner)["ownerReferences"]
        del self.cluster.objects["datavolumes", self.claim]
        return self.disk_uid

    def administrator_removes_it(self):
        for kind in ("datavolumes", "pvc"):
            self.cluster.objects.pop((kind, self.claim), None)

    async def gets_a_vm(self, *, polled=True):
        """The dispatcher asks for it and looks whether it is ready. It never is."""
        assert await self.start()
        vm = await self.record()
        assert vm["status"] == "created" and vm["vm_uid"], vm
        if polled:
            await self.provisioner.query_status(self.owner)
        self.the_guest(answers=False)
        return self.disk_uid

    async def its_vm_was_reached(self):
        await self.provisioner._set_vm_context(
            self.owner,
            {
                "ssh_host": "10.42.0.91",
                "ssh_port": 22,
                "ssh_host_key_fingerprint": "SHA256:" + "A" * 43,
                "ssh_verified_at": 1.0,
            },
        )
        self.the_guest(answers=True)

    async def time_passes(self):
        """Until the node of a VM that was deleted has said that nothing of it runs."""
        if not self.vm_there:
            self.cluster.machines_stop()
            await self.controller_goes_on()
        await self.db.execute(
            "UPDATE jobs SET context=jsonb_set(context,'{vm,stop_without_guest}',"
            "(SELECT jsonb_object_agg(key,CASE WHEN key IN "
            "('sent_at','gone_at','removed_at') AND value<>'null' "
            "THEN to_jsonb(value::text::float-$2::float) ELSE value END) "
            "FROM jsonb_each(context#>'{vm,stop_without_guest}'))) "
            "WHERE id=$1 AND context#>'{vm,stop_without_guest}' IS NOT NULL",
            UUID(self.owner),
            float(SETTLE_S),
        )
        # And until the background looks at an ended Job of the shared pool again.
        await _long_ago(self.db, UUID(self.owner))

    def operator_deletes_the_vm(self, *, and_leaves_its_disk):
        """``kubectl delete vm``, or the same with ``--cascade=orphan``."""
        if and_leaves_its_disk:
            del self.cluster.objects["datavolumes", self.claim]["metadata"][
                "ownerReferences"
            ]
        self.cluster.operator_deletes_vm(self.owner)

    async def deletes(self, tries=6):
        """The Delete, again and again. What it answered before it was done."""
        answers = []
        for _ in range(tries):
            if (answer := await self.answer()) == DELETED:
                await self.is_gone()
                assert not self.vm_there
                return answers
            answers.append(answer)
            await self.time_passes()
        pytest.fail(f"The Delete never ends: {answers}")

    async def minutes(self, count=5):
        for _ in range(count):
            await self.background()
            await self.time_passes()

    async def is_refused(self, caplog):
        """The disk is not taken, and whoever has to look at it is told which."""
        disk, there = self.disk_uid, self.vm_there
        for _ in range(2):
            status, detail = await self.delete()
            goes_along = there and not self.lasting
            assert (status, detail["code"]) == (
                409,
                "vm_stop_needs_help" if goes_along else "vm_disk_unknown",
            )
            if not goes_along:
                assert self.claim in detail["message"] and disk in detail["message"]
            assert self.disk_uid == disk and self.vm_there is there
        assert disk in caplog.text


@pytest.fixture
def made(db, monkeypatch):
    monkeypatch.setattr(never_made, "Job", OnNodes)

    async def make(lane, lasting, before="nothing"):
        """``before``: "a_disk": it had a VM that was used."""
        job = await never_made._job(db, monkeypatch, before, lane)
        await prepare_checkpoint_rows(db, UUID(job.owner), checkpoint_count=2)
        job.cluster.__class__, job.lasting = Nodes, lasting
        if job.disk_uid is not None:
            volume = job.cluster.objects["datavolumes", job.claim]
            job.cluster._is_owned(
                job.cluster.objects["pvc", job.claim], volume["metadata"]["uid"]
            )
        job.monkeypatch = monkeypatch
        monkeypatch.setattr(controller_module, "VM_PERSISTENT_ROOTDISK", lasting)
        monkeypatch.setenv("VM_PERSISTENT_ROOTDISK", str(lasting).lower())
        if before == "a_disk" and not lasting:
            # That disk went with its VM.
            job.administrator_removes_it()
            context = await job.context()
            context["last_vm"]["rootdisk"] = None
            await db.execute("UPDATE jobs SET context=$1::jsonb", json.dumps(context))
        return job

    return make


# --- after the administrator has helped --------------------------------------


@pytest.mark.asyncio
@LANES
@INSTALLATION
@pytest.mark.parametrize("cancelled", [True, False])
async def test_the_delete_ends_once_the_disk_is_removed(
    made, caplog, lane, lasting, cancelled
):
    """The Job never had a VM, and somebody's files have the name of its disk."""
    job = await made(lane, lasting)
    job.breaks("never_sent")
    await job.fails_to_start()
    job.files_are_put_there()
    if cancelled:
        await job.cancel()
        await job.minutes(1)
    await job.is_refused(caplog)

    job.administrator_removes_it()

    await job.deletes(2)


# --- a disk that was there before the first VM -------------------------------


@pytest.mark.asyncio
@LANES
@INSTALLATION
@pytest.mark.parametrize("status", ["paused", "failed", "cancelled"])
async def test_files_that_were_there_before_the_first_vm_stay(
    db, made, caplog, lane, lasting, status
):
    job = await made(lane, lasting)
    files = job.files_are_put_there()
    assert await job.gets_a_vm() == files
    await db.execute("UPDATE jobs SET status=$1::text", status)

    await job.is_refused(caplog)

    # A VM of the Job has run on it: from now on it is the Job's.
    await job.its_vm_was_reached()
    assert names_the_disk([await job.record()], files) is True
    await job.deletes()


@pytest.mark.asyncio
@LANES
@INSTALLATION
async def test_files_that_came_after_a_start_that_failed_stay(
    db, made, tmp_path, caplog, lane, lasting
):
    """The Resume has proven that the first disk is gone, and forgets it."""
    job = await made(lane, lasting)
    repaired = job.breaks("vm")
    await job.fails_to_start()
    assert await job.resume(tmp_path) == (200, "queued")
    assert job.disk_uid is None
    repaired()
    files = job.files_are_put_there()
    assert await job.gets_a_vm() == files
    await db.execute("UPDATE jobs SET status='paused'")

    await job.is_refused(caplog)


@pytest.mark.asyncio
@LANES
@INSTALLATION
@pytest.mark.parametrize("polled", [True, False])
async def test_the_disk_of_its_first_vm_is_its_own(db, made, lane, lasting, polled):
    job = await made(lane, lasting)
    await job.gets_a_vm(polled=polled)
    await db.execute("UPDATE jobs SET status='paused'")

    assert all(status == 503 for status, _code in await job.deletes())


# --- a mark on the record of a VM that is there ------------------------------


async def _daemon_reports(owner):
    """The first word of a VM."""
    vm = await owner.record()
    identity = VmGuestIdentity(
        owner.cluster.owner_kind, owner.owner, vm["provision_generation"]
    )
    said = {"ip": "10.42.0.91", "hostname": "agent", "pid": 7}
    answer = await record_register(owner.db, identity, said, authoritative=False)
    assert answer.merged


@pytest.mark.asyncio
@LANES
@INSTALLATION
async def test_a_mark_ends_when_its_vm_is_reached(db, made, lane, lasting):
    """A clean-up marks a disk, and stops because somebody works in the VM."""
    job = await made(lane, lasting)
    files = job.files_are_put_there()
    await job.gets_a_vm()
    vm = await job.record()
    assert await db.merge_vm_context_if_provision_generation(
        job.owner, vm["provision_generation"], {ROOTDISK_FOUND_KEY: True}
    )
    assert names_the_disk([await job.record()], files) is False

    await _daemon_reports(job)

    assert names_the_disk([await job.record()], files) is True
    await db.execute("UPDATE jobs SET status='paused'")
    await job.its_vm_was_reached()
    await job.deletes()


@pytest.mark.asyncio
async def test_so_does_that_of_a_session(db, monkeypatch):
    session = await _with_a_found_disk(db, monkeypatch, "started")
    files = session.disk_uid
    await session.writes(await session.record() | {ROOTDISK_FOUND_KEY: True})
    await session.names_the_claim()

    await _daemon_reports(session)

    assert names_the_disk([await session.record()], files) is True
    await session.ends()
    assert await session.flow() == {"status": "deleted"}
    assert session.disk_uid is None


# --- its own disk while its VM is ending -------------------------------------


@pytest.mark.asyncio
@LANES
@INSTALLATION
@pytest.mark.parametrize(
    ("polled", "by_hand"), [(True, False), (False, False), (True, True)]
)
async def test_its_own_disk_is_never_called_unknown(
    db, made, lane, lasting, polled, by_hand
):
    """The second VM has not booted, and its disk is not the one of the first."""
    job = await made(lane, lasting, "a_disk")
    first = (await job.record("last_vm"))["rootdisk_pvc_uid"]
    assert (await job.gets_a_vm(polled=polled) == first) is lasting
    await db.execute("UPDATE jobs SET status='paused'")
    if by_hand:
        job.cluster.operator_deletes_vm(job.owner)

    answers = await job.deletes()

    assert all(status == 503 for status, _code in answers), answers


@pytest.mark.asyncio
@LANES
@INSTALLATION
async def test_an_answer_that_was_lost_is_made_good_by_the_next_look(
    db, made, monkeypatch, lane, lasting
):
    """The answer to the creation did not name the disk yet."""
    job = await made(lane, lasting, "a_disk")
    before = (await job.record("last_vm"))["rootdisk_pvc_uid"]
    with monkeypatch.context() as slow:
        slow.setattr(job.controller, "_rootdisk_made_by", AsyncMock(return_value={}))
        disk = await job.gets_a_vm()
    assert names_the_disk([await job.record()], disk) is (disk == before)

    await job.provisioner.query_status(job.owner)

    assert names_the_disk([await job.record()], disk) is True


@pytest.mark.asyncio
@LANES
@INSTALLATION
@pytest.mark.parametrize("vm", ["there", "gone", "gone_and_the_volume_too"])
async def test_a_disk_that_is_being_deleted_is_waited_for(
    db, made, caplog, lane, lasting, vm
):
    """An administrator has deleted somebody's files. While something still uses the
    claim it stays. If that is the VM, the Delete stops it. A claim whose DataVolume
    is gone already gets its own mark a moment later."""
    job = await made(lane, lasting)
    if vm == "there":
        job.files_are_put_there()
        await job.gets_a_vm()
    else:
        job.breaks("never_sent")
        await job.fails_to_start()
        job.files_are_put_there()
    await db.execute("UPDATE jobs SET status='paused'")
    before = await job.as_it_is()
    claim = job.cluster.objects["pvc", job.claim]
    if vm == "there":
        job.cluster._delete("datavolumes", job.claim)
    elif vm == "gone":
        claim["metadata"]["deletionTimestamp"] = "2026-12-24T09:00:00Z"
    else:
        job.cluster._is_owned(claim, str(uuid4()))
    going = bool(claim["metadata"].get("deletionTimestamp"))
    assert going is (vm != "gone_and_the_volume_too") and job.disk_uid is not None

    if vm != "there":
        for _ in range(2):
            assert await job.answer() == NOT_KNOWN
            assert await job.as_it_is() == before
        # A claim that never goes needs an administrator, who has to find it.
        assert f"its disk {job.claim} is being deleted" in caplog.text
        claim["metadata"]["deletionTimestamp"] = "2026-12-24T09:00:00Z"
    assert all(status == 503 for status, _code in await job.deletes())


@pytest.mark.asyncio
@LANES
@INSTALLATION
@pytest.mark.parametrize("why", ["not_read", "older_controller"])
async def test_nobody_says_now_who_made_the_disk(
    db, made, monkeypatch, caplog, lane, lasting, why
):
    job = await made(lane, lasting)
    job.breaks("never_sent")
    await job.fails_to_start()
    job.files_are_put_there()
    before = await job.as_it_is()

    with monkeypatch.context() as now:
        if why == "not_read":
            now.setattr(
                job.controller,
                "_get_dv",
                AsyncMock(side_effect=ApiException(status=500)),
            )
        else:
            now.setattr(job.controller, "_rootdisk_made_by", AsyncMock(return_value={}))
        for _ in range(2):
            assert await job.answer() == NOT_KNOWN
        assert await job.as_it_is() == before

    await job.is_refused(caplog)


# --- a Resume meanwhile ------------------------------------------------------


@pytest.mark.asyncio
@LANES
@INSTALLATION
@pytest.mark.parametrize("status", ["failed", "paused"])
async def test_a_resume_just_before_the_clean_up_wins(
    db, made, monkeypatch, lane, lasting, status
):
    """The person was told that the Job goes on, and it does."""
    job = await made(lane, lasting)
    disk = await job.gets_a_vm()
    await db.execute("UPDATE jobs SET status=$1::text", status)
    begin = JobVMWithoutCharge.begin

    async def and_a_resume(self, row):
        result = await begin(self, row)
        text = {"queued_feedback": "one more page"}
        if lane == "pinned":
            assert await db.queue_job_for_resume(job.owner, text)
        else:
            assert await db.queue_stateless_job_for_resume(
                job.owner, text, priority=0, fair_key=None, expected_status=status
            )
        return result

    with monkeypatch.context() as now:
        now.setattr(JobVMWithoutCharge, "begin", and_a_resume)
        answer = await job.answer()

    assert answer[0] in (409, 503), answer
    assert await job.status() == "paused"
    assert (await job.context())["queued_feedback"] == "one more page"
    assert (job.disk_uid, job.vm_there) == (disk, True)
    assert not await job.open_clean_ups()
    assert await checkpoint_row_counts(db, UUID(job.owner)) != (0, 0, 0)


async def _with(job, left):
    """What is left of its last VM."""
    if left == "vm":
        return await job.gets_a_vm()
    context = await job.context()
    context["vm"] = context.pop("last_vm")
    assert (context["vm"]["rootdisk"] == "kept") is (left == "disk")
    await job.db.execute("UPDATE jobs SET context=$1::jsonb", json.dumps(context))
    return job.disk_uid


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("left", "lasting", "status", "moment"),
    [
        (left, lasting, status, moment)
        for left, lasting in (
            ("vm", True),
            ("vm", False),
            ("disk", True),
            ("nothing", False),
        )
        for status in ("failed", "paused")
        for moment in ("first", "last")
        # That one has ended, and there is nothing to clean up.
        if (left, status, moment) != ("nothing", "failed", "last")
    ],
)
async def test_a_resume_while_a_pinned_job_is_cleaned_up_wins(
    db, made, monkeypatch, left, lasting, status, moment
):
    """``last``: when all that the clean-up goes by has been read."""
    job = await made("pinned", lasting, before="nothing" if left == "vm" else "a_disk")
    disk = await _with(job, left)
    await db.execute("UPDATE jobs SET status=$1::text", status)
    resumes = []

    def after_a_resume(then):
        async def call(*args, **kwargs):
            if not resumes:
                text = {"queued_feedback": "one more page"}
                resumes.append(await db.queue_job_for_resume(job.owner, text))
            return await then(*args, **kwargs)

        return call

    with monkeypatch.context() as now:
        if moment == "first":
            controls = job.controls()
            work = controls.dependencies
            work.archive_and_cleanup_workspace = after_a_resume(
                work.archive_and_cleanup_workspace
            )
            now.setattr(job, "controls", lambda: controls)
        else:
            on, name = (
                (db, "cancel_job")
                if left == "nothing"
                else (job.provisioner, "capture_vm_teardown_identity")
            )
            now.setattr(on, name, after_a_resume(getattr(on, name)))
        answer = await job.answer()

    assert resumes == [True]
    assert answer == (409, "job_running")
    assert await job.status() == "paused"
    assert (await job.context())["queued_feedback"] == "one more page"
    assert (job.disk_uid, job.vm_there) == (disk, left == "vm")
    assert not await job.open_clean_ups()
    assert await checkpoint_row_counts(db, UUID(job.owner)) != (0, 0, 0)


@pytest.mark.asyncio
@INSTALLATION
@pytest.mark.parametrize("why", ["a_person", "the_job_itself"])
async def test_a_resume_without_a_text_wins_too(db, made, monkeypatch, lasting, why):
    """The Job was ``paused`` before and is after it, by a person or by itself."""
    job = await made("pinned", lasting)
    disk = await job.gets_a_vm()
    await db.execute("UPDATE jobs SET status='paused'")
    lifts = {}
    if why == "a_person":
        hold = {"version": 1, "source": "public_pause", "hold_id": str(uuid4())}
        await db.execute(
            "UPDATE jobs SET context=context||jsonb_build_object("
            "'_operator_pause_hold',$1::jsonb)",
            json.dumps(hold),
        )
        lifts = {"lift_operator_pause_hold": hold["hold_id"]}
    else:
        await db.execute('UPDATE jobs SET freeze_data=\'{"summary":"a question"}\'')
    begin = JobVMWithoutCharge.begin

    async def and_a_resume(self, row):
        result = await begin(self, row)
        assert await db.queue_job_for_resume(job.owner, {}, **lifts)
        return result

    with monkeypatch.context() as now:
        now.setattr(JobVMWithoutCharge, "begin", and_a_resume)
        assert await job.answer() == (409, "job_running")

    assert await job.status() == "paused"
    assert (job.disk_uid, job.vm_there) == (disk, True)
    assert not await job.open_clean_ups()


@pytest.mark.asyncio
@INSTALLATION
@pytest.mark.parametrize("status", ["paused", "failed"])
@pytest.mark.parametrize("guest", ["answers", "silent"])
async def test_a_resume_is_refused_once_the_delete_has_the_vm(
    db, made, tmp_path, lasting, status, guest
):
    """Its disk goes with that clean-up, and only the VM's record can finish it."""
    job = await made("pinned", lasting)
    await job.gets_a_vm()
    if guest == "answers":
        await job.its_vm_was_reached()
    await db.execute("UPDATE jobs SET status=$1::text", status)
    assert (await job.answer())[0] == 503
    assert "job_terminal_vm_release" in await job.open_clean_ups()
    before = await job.as_it_is()

    answered, detail = await job.resume(tmp_path)

    assert (answered, detail["code"]) == (409, "job_disk_being_deleted")
    text = {"queued_feedback": "one more page"}
    assert not await db.queue_job_for_resume(job.owner, text)
    assert not await db.shed_workspace_context(job.owner, "vm")
    assert await job.as_it_is() == before
    await job.deletes()


@pytest.mark.asyncio
@INSTALLATION
@pytest.mark.parametrize("status", ["paused", "failed"])
async def test_no_resume_comes_between_the_clean_up_and_its_note(
    db, made, monkeypatch, lasting, status
):
    """The clean-up of a Delete has the source of a Job's own end. The note tells
    them apart, so it is there from the same moment."""
    job = await made("pinned", lasting)
    await job.gets_a_vm()
    await job.its_vm_was_reached()
    await db.execute("UPDATE jobs SET status=$1::text", status)
    admit, resumes = job_vm_final_save._End.admit, []

    async def and_a_resume(self, **asked):
        permit = await admit(self, **asked)
        text = {"queued_feedback": "one more page"}
        resumes.append(await db.queue_job_for_resume(job.owner, text))
        return permit

    monkeypatch.setattr(job_vm_final_save._End, "admit", and_a_resume)

    await job.deletes()

    assert resumes and not any(resumes)


@pytest.mark.asyncio
@INSTALLATION
@pytest.mark.parametrize("guest", ["answers", "silent"])
async def test_a_resume_after_the_disk_has_gone_does_not_keep_the_job(
    db, made, monkeypatch, lasting, guest
):
    """It would go on without its files, and nobody would be told."""
    job = await made("pinned", lasting)
    await job.gets_a_vm()
    if guest == "answers":
        await job.its_vm_was_reached()
    await db.execute("UPDATE jobs SET status='paused'")
    cancel, resumes = db.cancel_job, []

    async def after_a_resume(*args, **kwargs):
        assert not job.vm_there and job.disk_uid is None
        text = {"queued_feedback": "one more page"}
        resumes.append(await db.queue_job_for_resume(job.owner, text))
        return await cancel(*args, **kwargs)

    monkeypatch.setattr(db, "cancel_job", after_a_resume)

    assert all(status == 503 for status, _code in await job.deletes())

    assert resumes == [True]


# --- a Resume beside a VM that was never ready -------------------------------


@pytest.mark.asyncio
@LANES
@pytest.mark.parametrize("commands", [False, True])
@pytest.mark.parametrize(
    ("status", "code"),
    [("paused", "job_vm_not_ready"), ("failed", "job_vm_still_there")],
)
async def test_a_resume_beside_a_vm_that_was_never_ready_says_what_to_do(
    db, made, tmp_path, lane, commands, status, code
):
    job = await made(lane, False)
    job.commands = commands
    await job.gets_a_vm()
    await db.execute("UPDATE jobs SET status=$1::text", status)
    before = await job.as_it_is()

    answered, detail = await job.resume(tmp_path)

    assert (answered, detail["code"]) == (409, code)
    assert await job.as_it_is() == before


@pytest.mark.asyncio
@LANES
@pytest.mark.parametrize("disk", ["goes_with_the_vm", "is_left", "outlives_every_vm"])
async def test_a_cancelled_job_on_a_found_disk_is_resumed_after_all(
    db, made, tmp_path, caplog, lane, disk
):
    """The whole way out that the WARNING and the Resume name. Where a VM owns its
    disk Kubernetes deletes both, so the files have to be copied out before."""
    job = await made(lane, disk == "outlives_every_vm")
    files = job.files_are_put_there()
    assert await job.gets_a_vm() == files
    await db.execute("UPDATE jobs SET status='paused'")
    caplog.clear()
    await job.cancel()
    await job.minutes()

    if disk != "outlives_every_vm":
        assert job.vm_there and job.disk_uid == files
        assert len(_named(caplog, files)) == 1
        answered, detail = await job.resume(tmp_path)
        assert (answered, detail["code"]) == (409, "job_vm_still_there")
        job.operator_deletes_the_vm(and_leaves_its_disk=disk == "is_left")
        await job.minutes()

    assert not job.vm_there and not await job.open_clean_ups()
    assert job.disk_uid == (None if disk == "goes_with_the_vm" else files)
    assert await job.resume(tmp_path) == (200, "queued")
    assert "vm" not in await job.context()
    assert await job.gets_a_vm() == job.disk_uid is not None
    assert (job.disk_uid == files) is (disk != "goes_with_the_vm")


@pytest.mark.asyncio
@LANES
@pytest.mark.parametrize("status", ["failed", "cancelled"])
@pytest.mark.parametrize("given_up", ["after_the_end", "while_it_waited"])
async def test_an_ended_job_is_resumed_after_an_operator_deleted_its_vm(
    db, made, tmp_path, lane, status, given_up
):
    """The same way out, for a Job whose own disk goes with its VM."""
    job = await made(lane, False)
    manager = VMInstanceManager(
        job.provisioner,
        None,
        None,
        db,
        workspace_recovery_store=VMWorkspaceRecoveryStore(db),
    )
    reaper = InstanceLifecycleReconciler([manager])

    async def minutes():
        for _ in range(8):
            await job.background()
            await reaper.tick()
            await _minutes_pass(db, UUID(job.owner))
            await job.time_passes()

    disk = await job.gets_a_vm()
    await db.execute("UPDATE jobs SET status='paused'")
    if given_up == "while_it_waited":
        await minutes()
    if status == "cancelled":
        await job.cancel()
    else:
        await db.execute(
            "UPDATE jobs SET status='failed',completed_at=now()-interval '1 hour'"
        )
    await minutes()
    assert job.vm_there and job.disk_uid == disk
    assert (await job.resume(tmp_path))[0] == 409

    job.operator_deletes_the_vm(and_leaves_its_disk=False)
    await minutes()

    assert not await job.open_clean_ups() and job.disk_uid is None
    assert await job.resume(tmp_path) == (200, "queued")
    assert await job.gets_a_vm() == job.disk_uid not in {None, disk}


# --- Cancel ------------------------------------------------------------------


def _named(caplog, disk):
    return [
        record.getMessage()
        for record in caplog.records
        if record.levelno == logging.WARNING and disk in record.getMessage()
    ]


@pytest.mark.asyncio
@LANES
@INSTALLATION
@pytest.mark.parametrize("vm", ["there", "never_made"])
async def test_a_cancel_leaves_a_disk_that_was_only_found(
    db, made, caplog, lane, lasting, vm
):
    job = await made(lane, lasting)
    if vm == "never_made":
        job.breaks("never_sent")
        await job.fails_to_start()
    files = job.files_are_put_there()
    if vm == "there":
        assert await job.gets_a_vm() == files
        await db.execute("UPDATE jobs SET status='paused'")
    caplog.clear()

    await job.cancel()
    await job.minutes()

    assert await job.status() == "cancelled"
    assert job.disk_uid == files
    if lasting or vm == "never_made":
        assert not job.vm_there and not await job.open_clean_ups()
    # Once, and not once a minute.
    assert len(_named(caplog, files)) == 1, _named(caplog, files)
    await job.is_refused(caplog)


@pytest.mark.asyncio
@LANES
@INSTALLATION
@pytest.mark.parametrize("before", ["nothing", "a_disk"])
async def test_a_silent_vm_goes_with_a_delete_after_the_cancel(
    db, made, lane, lasting, before
):
    """Nothing can be saved, so the Cancel does not take it. The Delete does."""
    job = await made(lane, lasting, before)
    await job.gets_a_vm()
    await db.execute("UPDATE jobs SET status='paused'")
    await job.cancel()
    await job.minutes()
    assert await job.status() == "cancelled"
    assert job.vm_there and job.disk_uid is not None and await job.open_clean_ups()

    await job.deletes()
