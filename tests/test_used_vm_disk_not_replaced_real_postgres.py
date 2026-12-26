"""A VM's disk that was used is not replaced by an empty one, on real PostgreSQL.

CDI calls a disk Failed when its import failed, and also when it is a finished
clone whose volume is lost. Only the first one is made anew. It says nothing of
the lost volume of an imported disk; that is refused too. The provisioner, the
controller's HTTP handlers, the route by which the controller asks, and the
store are the real ones; Kubernetes is faked.
"""
# ruff: noqa: F811 -- imported pytest fixtures and their parameter names

from __future__ import annotations

import copy
import json
import time
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import UUID, uuid4

import httpx
import pytest

from orchestrator.services import vm_thread_legacy_absence as legacy
from orchestrator.services.dispatch_guards import vm_provisioning_decision
from orchestrator.services.vm_kept_disk import KeptDiskNotThere
from orchestrator.services.vm_rootdisk_use import of_the_vm_before
from orchestrator.services.workspace_suspension import WorkspaceSuspensionService
from tests.test_job_vm_final_save_real_postgres import _delete_by_person
from tests.test_session_vm_never_made_real_postgres import (
    CREATED_BY,
    MADE_FOR,
    Installation,
    Namespace,
)
from tests.test_vm_lifecycle_cleanup_real_postgres import (
    _schema,
    _schema_applied,  # noqa: F401
    _session,
    db as _db_fixture,
    pg_dsn,  # noqa: F401
    postgres_db_fixture,  # noqa: F401
    profiled_idle_image_policy,  # noqa: F401
)
from vm_controller import controller as controller_module

db = _db_fixture

UNUSABLE = (
    "The disk of this VM can't be used. It may still hold files, so it was not "
    "replaced. An operator has to look at it before the VM can start."
)
# The marks of CDI 1.60 to 1.66 on the claim of a finished disk, and what its
# DataVolume reads while the volume is lost.
POD = "cdi.kubevirt.io/storage.pod.phase"
FINISHED = {
    "import": ({POD: "Succeeded"}, "Succeeded"),
    "clone": ({"cdi.kubevirt.io/clonePhase": "Succeeded"}, "Failed"),
}
FATAL = "cdi.kubevirt.io/storage.import.fatalError"

TEMPLATE = """\
apiVersion: kubevirt.io/v1
kind: VirtualMachine
metadata:
  name: agent-vm-${JOB_ID}
spec:
  dataVolumeTemplates:
    - metadata:
        name: agent-vm-${JOB_ID}-rootdisk
      spec:
        source:
          registry:
            url: docker://${VM_IMAGE}
  template:
    spec: {}
"""


class Cluster(Namespace):
    """The namespace, where a VM and its disk can also be made."""

    def create_namespaced_custom_object(self, *, plural, body, **_kwargs):
        name = body["metadata"]["name"]
        made = copy.deepcopy(body)
        made["metadata"] |= {"uid": str(uuid4()), "resourceVersion": "1"}
        self.objects[plural, name] = made
        if plural == "datavolumes":
            made["status"] = {"phase": "ImportScheduled"}
            if ("pvc", name) in self.objects:
                # CDI takes over a claim that it finds.
                owner = self.objects["pvc", name]["metadata"]["ownerReferences"][0]
                owner["uid"] = made["metadata"]["uid"]
            else:
                self.make_claim(made)["status"]["phase"] = "Bound"
        if plural == "virtualmachines":
            self.make_its_disks(made["metadata"], made["spec"])
        return copy.deepcopy(made)

    def make_its_disks(self, vm, spec):
        """KubeVirt makes the DataVolumes in the spec of a VM. They go with the VM."""
        for template in spec.get("dataVolumeTemplates", ()):
            name = template["metadata"]["name"]
            if ("datavolumes", name) in self.objects:
                continue
            volume = self.put("datavolumes", name)
            volume["status"]["phase"] = "ImportScheduled"
            volume["metadata"]["labels"] = {
                **template["metadata"].get("labels", {}),
                CREATED_BY: vm["uid"],
            }
            volume["metadata"]["ownerReferences"] = [
                {
                    "kind": "VirtualMachine",
                    "name": vm["name"],
                    "uid": vm["uid"],
                    "controller": True,
                }
            ]
            self.make_claim(volume)["status"]["phase"] = "Bound"

    def disk_reads(self, owner, volume, claim, **annotations):
        """How the DataVolume and its claim stand from now on."""
        name = f"agent-vm-{owner}-rootdisk"
        self.objects["datavolumes", name]["status"]["phase"] = volume
        self.objects["pvc", name]["status"]["phase"] = claim
        marks = self.objects["pvc", name]["metadata"]["annotations"]
        self.objects["pvc", name]["metadata"]["annotations"] = {
            **{key: marks[key] for key in marks if key == MADE_FOR},
            **annotations,
        }

    def import_failed(self, owner):
        self.disk_reads(owner, "Failed", "Bound", **{POD: "Failed", FATAL: "true"})

    def volume_lost(self, owner, made_by="import"):
        marks, reads = FINISHED[made_by]
        self.disk_reads(owner, reads, "Lost", **marks)

    def volume_is_back(self, owner, made_by="import"):
        self.disk_reads(owner, "Succeeded", "Bound", **FINISHED[made_by][0])


class Hosting(Installation):
    """The installation, with starts. ``kind`` and ``owner`` have one VM disk."""

    #: What happens in the cluster once SRW has seen the kept disk there, before the
    #: controller gets the next creation. Nobody asks for the disk again in between.
    meanwhile = None

    def __init__(self, db, monkeypatch, kind, owner, pvc_uid=None):
        super().__init__(db, monkeypatch)
        self.kind, self.owner = kind, str(owner)
        self.cluster = Cluster()
        self.controller.k8s_client = self.cluster
        self.controller.core_api = self.cluster
        self.controller.coordination_api = self.cluster
        self.controller.template_text = TEMPLATE
        monkeypatch.setattr(controller_module, "VM_PERSISTENT_ROOTDISK", True)
        monkeypatch.setattr(controller_module, "ORCHESTRATOR_ID", "test-oid")
        if pvc_uid is not None:
            self.cluster.make_disk(self.owner, "the-one-before")
            for key in ("datavolumes", "pvc"):
                made = self.cluster.objects[key, f"agent-vm-{owner}-rootdisk"]
                made["metadata"]["labels"]["srw.io/owner-kind"] = kind
            self.cluster.disk(self.owner)["metadata"]["uid"] = pvc_uid
            self.cluster.volume_is_back(self.owner)

    async def _controller_answers(self, request):
        if request.method != "POST":
            return await super()._controller_answers(request)
        if self.meanwhile is not None:
            happens, self.meanwhile = self.meanwhile, None
            happens()
        self.requests.append("POST")
        answer = await self.controller.http_create(
            SimpleNamespace(json=AsyncMock(return_value=json.loads(request.content)))
        )
        return httpx.Response(answer.status, content=answer.body)

    @property
    def disk_uid(self):
        disk = self.cluster.disk(self.owner)
        return disk and disk["metadata"]["uid"]

    async def record(self, name="vm"):
        if self.kind == "job":
            row, column = await self.db.get_job(self.owner), "context"
        else:
            row, column = await self.db.get_thread(self.owner), "metadata"
        value = row[column]
        return (json.loads(value) if isinstance(value, str) else value)[name]

    async def start(self):
        if self.kind == "job":
            return await self.provisioner.create_vm(self.owner)
        thread = await self.db.get_thread(self.owner)
        return await self.provisioner.create_thread_vm(
            self.owner,
            expected_runtime_generation=str(thread["runtime_generation"]),
            expected_vm_context=json.loads(thread["metadata"]).get("vm")
            if isinstance(thread["metadata"], str)
            else thread["metadata"].get("vm"),
        )

    async def asks(self, source="controller_failed_dv_recreate", **changed):
        """The controller's question, as the route answers it."""
        return await self.controller._workspace_cleanup_authority_request(
            "/api/internal/vm-workspace-cleanup-authority/acquire",
            {
                "source": source,
                "owner_kind": self.kind,
                "owner_id": self.owner,
                "pvc_uid": self.disk_uid,
                "dv_uid": "dv-uid",
                "provision_generation": str(uuid4()),
                "request_id": str(uuid4()),
                **changed,
            },
            operation="recovery-cleanup-acquire",
        )


async def _write(db, kind, owner, **records):
    """Replace what the owner's row says about its VMs."""
    table, column = ("jobs", "context") if kind == "job" else ("threads", "metadata")
    await db.execute(
        f"UPDATE {table} SET {column}=({column}-'vm'-'last_vm')||$2::jsonb WHERE id=$1",
        UUID(str(owner)),
        json.dumps(records),
    )


async def _stopped(db, kind, owner, generation):
    """It is on record that the VM of this generation does not run."""
    receipt = {
        "owner_kind": kind,
        "scope": "vm",
        "provisioner": "vm",
        "runtime_incarnation": generation,
    }
    assert await db.claim_managed_repository_workspace_retirement(str(owner), **receipt)
    assert await db.record_managed_repository_workspace_process_zero(
        str(owner), **receipt
    )


async def _owner(db, monkeypatch, kind):
    """A Job or a Session whose VM was ready, and is gone. Its disk was kept."""
    if kind == "job":
        await _schema(db)
        owner = uuid4()
        identity = {key: str(uuid4()) for key in ("generation", "vm_uid", "pvc_uid")}
        await db.execute(
            "INSERT INTO jobs(id,description,status,execution_lane,context,"
            "config_override) VALUES($1,'a VM','created','pinned',$2::jsonb,"
            '\'{"workspace":{"backend":"vm"}}\')',
            owner,
            json.dumps(
                {
                    "vm": {
                        "status": "ready",
                        "provision_generation": identity["generation"],
                    }
                }
            ),
        )
    else:
        owner, identity = await _session(db, status="created")
    await _stopped(db, kind, owner, identity["generation"])
    vm = {
        "status": "deleted",
        "rootdisk": "kept",
        "provision_generation": identity["generation"],
        "identity_authenticated": True,
        "identity_provision_generation": identity["generation"],
        "vm_uid": identity["vm_uid"],
        "_runtime_incarnation": identity["vm_uid"],
        "rootdisk_pvc_uid": identity["pvc_uid"],
        "ssh_verified_at": time.time() - 3600,
    }
    # The Resume of a Job puts the record of its old VM aside.
    await _write(db, kind, owner, vm=vm)
    if kind == "job":
        assert await db.shed_workspace_context(str(owner), "vm")
    return Hosting(db, monkeypatch, kind, owner, identity["pvc_uid"])


BOTH = pytest.mark.parametrize("kind", ["job", "thread"])


# --- what the route answers --------------------------------------------------

P = "the disk"
OTHER = str(uuid4())
READY = {"ssh_verified_at": 1.0}
NEVER = {"ssh_verified_at": None, "registered_at": None}


@pytest.mark.asyncio
@BOTH
@pytest.mark.parametrize(
    ("vm", "allowed"),
    [
        # The record names this disk.
        ({"rootdisk_pvc_uid": P, **READY}, False),
        ({"rootdisk_pvc_uid": P, **NEVER, "registered_at": "2026-12-24"}, False),
        ({"rootdisk_pvc_uid": P, **NEVER}, True),
        ({"rootdisk_pvc_uid": P, **NEVER, "rootdisk": "kept"}, True),
        # An older record does not say whether its VM was ready.
        ({"rootdisk_pvc_uid": P}, False),
        # A start that did not get this far keeps what the one before knew.
        ({"previous_rootdisk": {"pvc_uid": P, "used": True}, **NEVER}, False),
        ({"previous_rootdisk": {"pvc_uid": P, "used": False}, **NEVER}, True),
        ({"previous_rootdisk": {"pvc_uid": OTHER, "used": True}, **NEVER}, True),
        (
            {
                "rootdisk_pvc_uid": P,
                "previous_rootdisk": {"pvc_uid": P, "used": True},
                **NEVER,
            },
            False,
        ),
        # Kept, and nobody says which one.
        ({"rootdisk": "kept", **NEVER}, False),
        (
            {
                "rootdisk_pvc_uid": P,
                "previous_rootdisk": {"pvc_uid": None, "used": True},
                **NEVER,
            },
            False,
        ),
        # Its creation made the disk itself.
        ({"rootdisk_pvc_uid": P, "previous_rootdisk": None, **NEVER}, True),
        ({"rootdisk_pvc_uid": P, "previous_rootdisk": None, **READY}, False),
        # The answer of the first create was lost: nothing ever ran.
        ({"status": "failed", **NEVER}, True),
        ({"rootdisk_pvc_uid": OTHER, **READY}, True),
        # Nobody can read it.
        ("broken", False),
    ],
)
async def test_the_records_say_whether_a_disk_was_used(
    db, monkeypatch, kind, vm, allowed
):
    hosting = await _owner(db, monkeypatch, kind)

    def named(value):
        if isinstance(value, dict):
            return {key: named(item) for key, item in value.items()}
        return hosting.disk_uid if value == P else value

    await _write(db, kind, hosting.owner, vm=named(vm))

    answer = await hosting.asks()

    assert answer["allowed"] is allowed
    assert answer["reason"] == (None if allowed else "disk_unusable")
    # A refusal leaves nothing open that End or Delete would have to wait for.
    assert len(await hosting.clean_ups(hosting.owner)) == allowed


@pytest.mark.asyncio
async def test_the_record_that_a_resume_of_a_job_puts_aside_counts(db, monkeypatch):
    hosting = await _owner(db, monkeypatch, "job")

    assert (await hosting.asks())["reason"] == "disk_unusable"


@pytest.mark.parametrize(
    ("newer", "older", "used"),
    [
        # The later VM was never ready, and the one before it was.
        ({**NEVER}, {"rootdisk_pvc_uid": P, **READY}, True),
        ({**NEVER}, {"rootdisk_pvc_uid": P, **NEVER}, False),
        ({**NEVER}, {"rootdisk_pvc_uid": OTHER, **READY}, False),
        # A disk was kept, and nobody says which one: it may be this one ...
        ({**NEVER}, {"rootdisk": "kept"}, True),
        # ... but not when the later VM got a new one.
        ({"previous_rootdisk": None, **NEVER}, {"rootdisk": "kept"}, False),
        ({"previous_rootdisk": None, **READY}, {"rootdisk": "kept"}, True),
    ],
)
def test_the_next_record_keeps_what_any_of_them_says(newer, older, used):
    newer = {"rootdisk_pvc_uid": P, **newer}

    kept = of_the_vm_before(newer, older)["previous_rootdisk"]

    assert kept == {"pvc_uid": P, "used": used}


@pytest.mark.asyncio
async def test_a_new_disk_is_not_the_one_that_was_kept(db, monkeypatch):
    hosting = await _owner(db, monkeypatch, "job")
    vm = {"rootdisk_pvc_uid": hosting.disk_uid, "previous_rootdisk": None, **NEVER}
    await _write(db, "job", hosting.owner, vm=vm, last_vm={"rootdisk": "kept"})

    assert (await hosting.asks())["allowed"]


@pytest.mark.asyncio
@BOTH
async def test_an_owner_nobody_knows_is_not_a_yes(db, monkeypatch, kind):
    hosting = await _owner(db, monkeypatch, kind)

    answer = await hosting.asks(owner_id=str(uuid4()))

    assert (answer["allowed"], answer["reason"]) == (False, "disk_unusable")


@pytest.mark.asyncio
@BOTH
async def test_a_repeated_question_is_answered_by_the_record_of_now(
    db, monkeypatch, kind
):
    hosting = await _owner(db, monkeypatch, kind)
    vm = {"rootdisk_pvc_uid": hosting.disk_uid, **NEVER}
    await _write(db, kind, hosting.owner, vm=vm)
    same = {"provision_generation": str(uuid4()), "request_id": str(uuid4())}
    assert (await hosting.asks(**same))["allowed"]

    await _write(db, kind, hosting.owner, vm={**vm, **READY})

    assert (await hosting.asks(**same))["reason"] == "disk_unusable"


@pytest.mark.asyncio
@BOTH
async def test_a_used_disk_is_still_taken_over(db, monkeypatch, kind):
    hosting = await _owner(db, monkeypatch, kind)

    assert (await hosting.asks(source="controller_rootdisk_adopt"))["allowed"]


# --- a start -----------------------------------------------------------------


def _is_refused(hosting, vm, disk):
    assert (vm["status"], vm["error"]) == ("failed", UNUSABLE)
    assert vm["error_code"] == "disk_unusable"
    assert hosting.disk_uid == disk
    assert hosting.cluster.deleted == []
    assert not [
        name for kind, name in hosting.cluster.objects if name.startswith("srw-cleanup")
    ]


@pytest.mark.asyncio
@BOTH
@pytest.mark.parametrize("known_by", ["import", "clone", "orchestrator"])
async def test_a_used_disk_whose_volume_is_gone_stays(db, monkeypatch, kind, known_by):
    """The claim is enough, and so are the records. It is asked once, and no pass
    asks again."""
    hosting = await _owner(db, monkeypatch, kind)
    disk = hosting.disk_uid
    if known_by != "orchestrator":
        hosting.cluster.volume_lost(hosting.owner, known_by)
        await _write(db, kind, hosting.owner)
    else:
        hosting.cluster.import_failed(hosting.owner)

    assert not await hosting.start()

    vm = await hosting.record()
    _is_refused(hosting, vm, disk)
    assert await hosting.clean_ups(hosting.owner) == []
    # What the dispatcher makes of it: it gives the Job up, with this text.
    assert (
        vm_provisioning_decision(
            vm,
            provision_attempts=1,
            max_provision_attempts=3,
            now=time.time(),
            timeout_s=900,
        )
        == "parked"
    )


async def _import_failed(hosting):
    """Its VM was made and waited for the disk. Says where its record is."""
    name = "last_vm" if hosting.kind == "job" else "vm"
    vm = {**await hosting.record(name), **NEVER}
    del vm["rootdisk"]
    await _write(hosting.db, hosting.kind, hosting.owner, **{name: vm})
    hosting.cluster.import_failed(hosting.owner)
    return name


async def _resume_after_a_failed_start(hosting):
    """Resume puts the record of the VM that did not start aside. An operator has
    to settle first, after any failed creation, that this VM does not run."""
    generation = (await hosting.record())["provision_generation"]
    await _stopped(hosting.db, "job", hosting.owner, generation)
    assert await hosting.db.shed_workspace_context(hosting.owner, "vm")


@pytest.mark.asyncio
async def test_every_later_start_of_a_job_is_refused_too(db, monkeypatch):
    """A start wipes the record of the VM before it, and it must not forget."""
    hosting = await _owner(db, monkeypatch, "job")
    disk = hosting.disk_uid
    hosting.cluster.import_failed(hosting.owner)

    for _ in range(3):
        assert not await hosting.start()
        _is_refused(hosting, await hosting.record(), disk)
        await _resume_after_a_failed_start(hosting)


@pytest.mark.asyncio
async def test_no_pass_tries_the_start_of_a_session_again(db, monkeypatch):
    from orchestrator.services.session_provisioner import ensure_session_workspace

    hosting = await _owner(db, monkeypatch, "thread")
    hosting.cluster.volume_lost(hosting.owner)
    assert not await hosting.start()
    # Whether the kept disk is there, and then for the VM.
    asked = list(hosting.requests)
    assert asked == ["GET", "POST"]
    await db.execute(
        "UPDATE threads SET metadata=jsonb_set(metadata,'{config_override}',"
        '\'{"workspace":{"backend":"vm"}}\') WHERE id=$1',
        UUID(hosting.owner),
    )
    suspension = SimpleNamespace(
        _vm_provisioner=hosting.provisioner, restore=AsyncMock()
    )

    await ensure_session_workspace(
        hosting.owner, db=db, provisioner=SimpleNamespace(), suspension=suspension
    )

    suspension.restore.assert_not_awaited()
    assert hosting.requests == asked


@pytest.mark.asyncio
@BOTH
async def test_a_failed_import_is_still_made_anew(db, monkeypatch, kind):
    hosting = await _owner(db, monkeypatch, kind)
    first = hosting.disk_uid
    await _import_failed(hosting)

    assert await hosting.start()

    vm = await hosting.record()
    assert (vm["status"], vm.get("error_code")) == ("created", None)
    assert hosting.disk_uid not in {None, first}
    assert vm["rootdisk_pvc_uid"] == hosting.disk_uid
    # Nothing that was known about the one before is held against this one.
    assert vm["previous_rootdisk"] is None
    assert await hosting.clean_ups(hosting.owner) == [
        ("controller_failed_dv_recreate", "recreated", False)
    ]


@pytest.mark.asyncio
@BOTH
async def test_files_put_back_under_a_failed_disk_stay(db, monkeypatch, kind):
    """The volume of a clone was lost, and an operator put its files back in a new
    claim. That one carries no mark of CDI, and no record knows it. Before the
    creation SRW refuses it: ``test_missing_vm_disk_real_postgres``."""
    hosting = await _owner(db, monkeypatch, kind)
    first = hosting.disk_uid

    def files_are_put_back():
        hosting.cluster.put_claim_back(hosting.owner)
        hosting.cluster.disk_reads(hosting.owner, "Failed", "Bound")

    hosting.meanwhile = files_are_put_back

    assert not await hosting.start()

    files = hosting.disk_uid
    assert files not in {None, first}
    _is_refused(hosting, await hosting.record(), files)


@pytest.mark.asyncio
@BOTH
async def test_a_claim_that_was_put_back_is_no_new_disk(db, monkeypatch, kind):
    """Its DataVolume is new, and names the creation of today."""
    hosting = await _owner(db, monkeypatch, kind)
    first = hosting.disk_uid

    def files_are_put_back():
        volume = f"agent-vm-{hosting.owner}-rootdisk"
        del hosting.cluster.objects["datavolumes", volume]
        hosting.cluster.put_claim_back(hosting.owner)

    hosting.meanwhile = files_are_put_back

    if kind == "job":
        # Its VM is made too, and the Job waits for a person.
        with pytest.raises(KeptDiskNotThere):
            await hosting.start()
    else:
        assert await hosting.start()

    files = hosting.disk_uid
    assert files not in {None, first}
    vm = await hosting.record()
    assert vm["rootdisk_pvc_uid"] == hosting.disk_uid == files
    # Somebody put it there, so it is never made anew, and it is not the owner's.
    known = {"pvc_uid": files, "used": True, "found": True}
    assert vm["previous_rootdisk"] == known


@pytest.mark.asyncio
@BOTH
@pytest.mark.parametrize("note", ["dropped", "left"])
async def test_the_disk_made_anew_is_started_on_again(db, monkeypatch, kind, note):
    """It names the controller's note of the failed import for good. ``left``: the
    controller stopped after the VM was made, before it dropped that note."""
    hosting = await _owner(db, monkeypatch, kind)
    name = await _import_failed(hosting)
    if note == "left":
        hosting.controller._delete_workspace_cleanup_carrier = AsyncMock()
    assert await hosting.start()
    vars(hosting.controller).pop("_delete_workspace_cleanup_carrier", None)
    assert len(await hosting.controller._list_workspace_cleanup_carriers()) == (
        note == "left"
    )
    disk = hosting.disk_uid
    hosting.cluster.volume_is_back(hosting.owner)
    # The VM worked on it and is gone.
    del hosting.cluster.objects["virtualmachines", f"agent-vm-{hosting.owner}"]
    vm = await hosting.record()
    await _stopped(db, kind, hosting.owner, vm["provision_generation"])
    vm |= {"status": "deleted", "rootdisk": "kept", **READY}
    await _write(db, kind, hosting.owner, **{name: vm})

    assert await hosting.start(), (await hosting.record())["error"]

    assert (await hosting.record())["rootdisk_pvc_uid"] == hosting.disk_uid == disk
    assert not await hosting.controller._list_workspace_cleanup_carriers()


@pytest.mark.asyncio
@pytest.mark.parametrize("made_by", FINISHED)
async def test_a_job_starts_on_its_disk_when_the_volume_is_back(
    db, monkeypatch, made_by
):
    """A Session does too, after End and Resume:
    tests/test_kept_disk_survives_failed_creation_real_postgres.py."""
    hosting = await _owner(db, monkeypatch, "job")
    disk = hosting.disk_uid
    hosting.cluster.volume_lost(hosting.owner, made_by)
    assert not await hosting.start()
    await _resume_after_a_failed_start(hosting)
    hosting.cluster.volume_is_back(hosting.owner, made_by)

    assert await hosting.start()

    vm = await hosting.record()
    assert (vm["status"], vm.get("error_code")) == ("created", None)
    assert vm["rootdisk_pvc_uid"] == hosting.disk_uid == disk
    assert vm["previous_rootdisk"] == {"pvc_uid": disk, "used": True}


@pytest.mark.asyncio
async def test_the_job_can_be_deleted_as_after_any_failed_start(db, monkeypatch):
    # The replay window of its create request has passed.
    monkeypatch.setattr(legacy, "LEGACY_VM_ABSENCE_SETTLE_DELAY_SECONDS", 0)
    hosting = await _owner(db, monkeypatch, "job")
    hosting.cluster.volume_lost(hosting.owner)
    assert not await hosting.start()
    await db.execute("UPDATE jobs SET status='failed' WHERE id=$1", UUID(hosting.owner))

    answer = await _delete_by_person(db, hosting.provisioner, hosting.owner)

    assert answer["status"] == "deleted"
    assert hosting.disk_uid is None and await db.get_job(hosting.owner) is None
    assert all(outcome for _s, outcome, _c in await hosting.clean_ups(hosting.owner))


@pytest.mark.asyncio
async def test_a_wake_from_a_save_keeps_the_reason(db, monkeypatch):
    """It used to say only that the creation failed."""
    hosting = await _owner(db, monkeypatch, "thread")
    disk = hosting.disk_uid
    vm = await hosting.record()
    await _write(db, "thread", hosting.owner, vm={**vm, "status": "suspended"})
    hosting.cluster.volume_lost(hosting.owner)
    service = WorkspaceSuspensionService()
    service.connect(
        db=db,
        snapshot_service=SimpleNamespace(is_available=True),
        container_provisioner=None,
        vm_provisioner=hosting.provisioner,
    )

    assert not await service.restore_thread_workspace(hosting.owner)

    _is_refused(hosting, await hosting.record(), disk)
