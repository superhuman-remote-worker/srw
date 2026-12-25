"""A Session whose VM upgrade failed can be ended and deleted, on real PostgreSQL.

The creation can fail after its lasting disk was made. End then proves that
nothing of that VM is left, and that proof deletes the disk. Everything here is
the real code: the provisioner, the controller's HTTP handlers, the route by
which the controller asks for permission, and the store. Only Kubernetes and
the object storage are faked, and the requests stay in this process.
"""
# ruff: noqa: F811 -- imported pytest fixtures and their parameter names

from __future__ import annotations

import copy
import json
import logging
import time
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock
from uuid import UUID, uuid4

import httpx
import pytest
from fastapi import FastAPI
from kubernetes.client import ApiClient
from kubernetes.client.exceptions import ApiException

from orchestrator.routers import vm_workspace_cleanup_authority as authority
from orchestrator.services import thread_uploads
from orchestrator.services import vm_thread_legacy_absence as legacy
from orchestrator.services.pinned_retirement import PinnedRetirementOperations
from orchestrator.services.vm_provisioner import VMProvisioner
from orchestrator.services.vm_rootdisk_use import ROOTDISK_FOUND_KEY
from orchestrator.services.vm_workspace_recovery_store import (
    VMWorkspaceRecoveryStore,
)
from tests.test_persistent_recycler_real_postgres import _install_vm_upgrade
from tests.test_pinned_vm_bound_no_source_end_real_postgres import _source_free_receipt
from tests.test_pinned_vm_legacy_failed_end_real_postgres import (
    _base_db,  # noqa: F401
    _begin_authorized,
    _legacy_failed,
    _metadata,
    _schema_applied,  # noqa: F401
    db as _db,
    pg_dsn,  # noqa: F401
    thread_schema,  # noqa: F401
)
from vm_controller import controller as controller_module
from vm_controller.controller import VMController

db = _db

SECRET = "x" * 64
#: What CDI writes on each claim that it makes, and KubeVirt on each DataVolume
#: that it makes from a template. One that they only found does not carry it.
MADE_FOR = "cdi.kubevirt.io/createdForDataVolume"
CREATED_BY = "kubevirt.io/created-by"


class Namespace:
    """The objects of the VM namespace, and the three APIs that read them.

    A VM takes its machine along when it goes, and its launcher Pod only once
    ``machines_stop`` is called. A claim that a Pod still uses is not removed,
    only marked, as Kubernetes does it.
    """

    owner_kind = "thread"

    def __init__(self):
        self.objects: dict[tuple[str, str], dict] = {}
        self.deleted: list[str] = []

    def put(self, kind, name, *, owner=None, generation=None, owned_by=None):
        metadata = {
            "name": name,
            "namespace": controller_module.VM_NAMESPACE,
            "uid": str(uuid4()),
            "resourceVersion": "1",
        }
        if owner is not None:
            metadata["labels"] = {
                "srw.io/owner-kind": self.owner_kind,
                "srw.io/owner-id": owner,
            }
        if generation is not None:
            metadata["annotations"] = {
                controller_module._PROVISION_GENERATION_ANNOTATION: generation
            }
        if owned_by is not None:
            metadata["ownerReferences"] = [
                {
                    "apiVersion": "v1",
                    "kind": owned_by[0],
                    "name": name,
                    "uid": owned_by[1],
                    "controller": True,
                }
            ]
        spec = {"containers": []} if kind == "pod" else {}
        self.objects[kind, name] = {"metadata": metadata, "spec": spec, "status": {}}
        return self.objects[kind, name]

    def make_disk(self, owner, generation):
        name = f"agent-vm-{owner}-rootdisk"
        volume = self.put("datavolumes", name, owner=owner, generation=generation)
        volume["status"]["phase"] = "Succeeded"
        self.make_claim(volume)

    def make_claim(self, volume):
        """As CDI makes it for this DataVolume, with the same labels."""
        name, uid = volume["metadata"]["name"], volume["metadata"]["uid"]
        claim = self.put("pvc", name, owned_by=("DataVolume", uid))
        claim["metadata"]["labels"] = dict(volume["metadata"]["labels"])
        claim["metadata"]["annotations"] = {MADE_FOR: uid}
        return claim

    def put_claim_back(self, owner, *, made_for=None):
        """An operator puts a claim with somebody's files under the name of this
        disk, and CDI gives it to the DataVolume. ``made_for``: it comes from a
        backup and still names the DataVolume that it was made for."""
        claim = self.disk(owner)["metadata"]
        claim["uid"] = str(uuid4())
        claim["annotations"] = {} if made_for is None else {MADE_FOR: made_for}
        return claim

    def make_vm(self, owner, generation):
        name = f"agent-vm-{owner}"
        self.put("virtualmachines", name, owner=owner, generation=generation)
        machine = self.put("virtualmachineinstances", name)
        self.put(
            "pod",
            "virt-launcher-" + name,
            owned_by=("VirtualMachineInstance", machine["metadata"]["uid"]),
        )

    def make_vm_with_its_disk(self, owner, generation, *, found=False):
        """As without persistent disks: KubeVirt makes the disk from the VM's
        template, without our mark. One that it finds it takes over. The server
        that stamped the disk is a little slow, so the times say nothing."""
        name = f"agent-vm-{owner}"
        self.make_vm(owner, generation)
        vm = self.objects["virtualmachines", name]
        vm["metadata"]["creationTimestamp"] = "2026-12-24T08:00:00Z"
        vm["spec"]["dataVolumeTemplates"] = [{"metadata": {"name": f"{name}-rootdisk"}}]
        volume = self.objects["datavolumes", f"{name}-rootdisk"]["metadata"]
        volume["annotations"] = {}
        volume["creationTimestamp"] = "2026-12-24T07:59:59Z"
        if not found:
            volume["labels"][CREATED_BY] = vm["metadata"]["uid"]
        volume["ownerReferences"] = [
            {
                "kind": "VirtualMachine",
                "name": name,
                "uid": vm["metadata"]["uid"],
                "controller": True,
            }
        ]

    def operator_deletes_vm(self, owner):
        """Its disk goes with it, if it is the VM's own."""
        self.machines_stop()
        self._delete("virtualmachines", f"agent-vm-{owner}")

    def machines_stop(self):
        for key in [key for key in self.objects if key[0] == "pod"]:
            del self.objects[key]
        for key, value in list(self.objects.items()):
            if value["metadata"].get("deletionTimestamp"):
                del self.objects[key]

    def disk(self, owner):
        return self.objects.get(("pvc", f"agent-vm-{owner}-rootdisk"))

    # --- the APIs ------------------------------------------------------------

    def _get(self, kind, name):
        if (kind, name) not in self.objects:
            raise ApiException(status=404)
        return copy.deepcopy(self.objects[kind, name])

    def _delete(self, kind, name, body=None):
        uid = self._get(kind, name)["metadata"]["uid"]
        if ((body or {}).get("preconditions") or {}).get("uid", uid) != uid:
            raise ApiException(status=409)
        if kind == "pvc" and any(kind == "pod" for kind, _name in self.objects):
            self.objects[kind, name]["metadata"]["deletionTimestamp"] = "now"
            return
        del self.objects[kind, name]
        self.deleted.append(kind)
        if kind == "virtualmachines":
            self.objects.pop(("virtualmachineinstances", name), None)
            for found, disk in list(self.objects):
                if found == "datavolumes" and any(
                    owner["uid"] == uid
                    for owner in self.objects[found, disk]["metadata"].get(
                        "ownerReferences", ()
                    )
                ):
                    self._delete(found, disk)
        elif kind == "datavolumes" and ("pvc", name) in self.objects:
            self._delete("pvc", name)

    def _list(self, kind):
        return {
            "items": [
                copy.deepcopy(value)
                for (found, _name), value in self.objects.items()
                if found == kind
            ]
        }

    def get_namespaced_custom_object(self, *, plural, name, **_kwargs):
        return self._get(plural, name)

    def delete_namespaced_custom_object(self, *, plural, name, body=None, **_kwargs):
        self._delete(plural, name, body)

    def read_namespaced_persistent_volume_claim(self, *, name, **_kwargs):
        return self._get("pvc", name)

    def delete_namespaced_persistent_volume_claim(self, *, name, body=None, **_kwargs):
        self._delete("pvc", name, body)

    def delete_namespaced_secret(self, *, name, **_kwargs):
        raise ApiException(status=404)

    def list_namespaced_pod(self, **_kwargs):
        # The controller reads Pods as objects of the client, not as dicts.
        answer = SimpleNamespace(data=json.dumps(self._list("pod")))
        return ApiClient().deserialize(answer, "V1PodList")

    def create_namespaced_lease(self, *, body, **_kwargs):
        name = body["metadata"]["name"]
        if ("lease", name) in self.objects:
            raise ApiException(status=409)
        self.objects["lease", name] = lease = copy.deepcopy(body)
        lease["metadata"] |= {"uid": str(uuid4()), "resourceVersion": "1"}
        return copy.deepcopy(lease)

    def read_namespaced_lease(self, *, name, **_kwargs):
        return self._get("lease", name)

    def replace_namespaced_lease(self, *, name, body, **_kwargs):
        self._get("lease", name)
        self.objects["lease", name] = copy.deepcopy(body)
        return copy.deepcopy(body)

    def list_namespaced_lease(self, **_kwargs):
        return self._list("lease")

    def delete_namespaced_lease(self, *, name, body=None, **_kwargs):
        self._delete("lease", name, body)


class Installation:
    """The orchestrator and the controller, connected to each other."""

    def __init__(self, db, monkeypatch):
        self.db = db
        self.cluster = Namespace()
        self.requests: list[str] = []
        self.lose_answers = 0
        self.now = 0.0

        self.controller = VMController.__new__(VMController)
        self.controller.k8s_client = self.cluster
        self.controller.core_api = self.cluster
        self.controller.coordination_api = self.cluster
        self.controller.headscale = SimpleNamespace(is_available=False)
        self.controller._guest_stop_observer = None
        monkeypatch.setattr(controller_module, "LIFECYCLE_HMAC_SECRET", SECRET.encode())
        monkeypatch.setattr(controller_module, "ORCHESTRATOR_URL", "http://srw.test")

        monkeypatch.setenv("VM_LIFECYCLE_HMAC_SECRET", SECRET)
        monkeypatch.setenv("VM_CONTROLLER_URL", "http://controller.test")
        monkeypatch.setenv("VM_MODE", "same-cluster")
        monkeypatch.setenv("VM_CREATION_RETRY_ENABLED", "false")
        monkeypatch.setattr(
            authority, "_store_factory", lambda: VMWorkspaceRecoveryStore(db)
        )
        application = FastAPI()
        application.include_router(authority.router)
        client = httpx.AsyncClient
        monkeypatch.setattr(
            httpx,
            "AsyncClient",
            lambda **kwargs: client(
                transport=httpx.ASGITransport(app=application),
                base_url=kwargs["base_url"],
            ),
        )
        self.provisioner = VMProvisioner()
        self.provisioner.connect(db)
        self.provisioner._http_client = client(
            transport=httpx.MockTransport(self._controller_answers),
            base_url="http://controller.test",
        )
        monkeypatch.setattr(legacy, "_first_seen", {})
        # The files of the Session's own workspace are in object storage.
        monkeypatch.setattr(
            thread_uploads,
            "purge_attested_pinned_virtual_workspace",
            AsyncMock(return_value=True),
        )

    async def _controller_answers(self, request: httpx.Request) -> httpx.Response:
        from aiohttp.test_utils import make_mocked_request

        self.requests.append(request.method)
        handler = {
            "DELETE": self.controller.http_delete,
            "GET": self.controller.http_status,
        }[request.method]
        answer = await handler(
            make_mocked_request(
                request.method,
                request.url.raw_path.decode(),
                match_info={"job_id": request.url.path.rsplit("/", 1)[-1]},
            )
        )
        if request.method == "DELETE" and self.lose_answers:
            self.lose_answers -= 1
            raise httpx.ReadTimeout("the answer was lost", request=request)
        return httpx.Response(answer.status, content=answer.body)

    async def prove(self, thread_id) -> str:
        """What End and Delete do first, after the replay window has passed."""
        self.now += legacy.LEGACY_VM_ABSENCE_SETTLE_DELAY_SECONDS
        thread = await self.db.get_thread(str(thread_id))
        generation = legacy.legacy_failed_vm_marker_generation(thread)
        legacy._first_seen.setdefault((str(thread_id), str(generation)), 0.0)
        return await legacy.settle_legacy_failed_vm_absence(
            thread,
            store=self.db,
            vm_provisioner=self.provisioner,
            logger=logging.getLogger(__name__),
            clock=lambda: self.now,
        )

    async def clean_ups(self, thread_id):
        return [
            (row["source"], row["outcome"], row["child"])
            for row in await self.db.fetch(
                "SELECT source,outcome,parent_admission_id IS NOT NULL AS child "
                "FROM vm_workspace_cleanup_admissions WHERE owner_id=$1 "
                "ORDER BY admitted_at",
                UUID(str(thread_id)),
            )
        ]


async def _never_made(db, monkeypatch, creation, status="failed"):
    """A Session whose VM creation failed after its lasting disk was made."""
    agent = None
    if creation == "first":
        thread, agent, generation, _marker = await _legacy_failed(db, monkeypatch)
        thread_id = str(thread["id"])
    else:
        ids, _binding, _before, generation = await _install_vm_upgrade(db)
        thread_id = ids["thread"]
        assert await db.merge_thread_vm_context_if_provision_generation(
            thread_id,
            generation,
            {
                "status": status,
                "error": "VM controller transport unavailable",
                "provisioned_at": time.time() - 3600,
            },
        )
    installation = Installation(db, monkeypatch)
    installation.cluster.make_disk(thread_id, generation)
    return installation, thread_id, generation, agent


async def _end(db, installation, thread_id, *, permanent):
    """The rest of End (soft) or Delete (permanent), after the proof."""
    thread = await db.get_thread(thread_id)
    retirement = await _begin_authorized(db, thread, permanent=permanent)
    # The upgrade is undone, so this is the Session without a VM that it was.
    assert retirement["context"]["workspace_backend"] == "virtual"
    assert retirement["context"].get("vm") is None
    await PinnedRetirementOperations(
        SimpleNamespace(
            store=db,
            vm_provisioner=installation.provisioner,
            agent_provisioner=SimpleNamespace(is_available=True),
            session_router=SimpleNamespace(),
            recovery_store=VMWorkspaceRecoveryStore(db),
            logger=logging.getLogger(__name__),
        )
    ).cleanup_pinned_thread_retirement(retirement, cleanup_agent_pod=False)
    if permanent:
        await db.delete_thread(
            thread_id,
            expected_runtime_retirement_token=retirement["token"],
            expected_runtime_generation=retirement["generation"],
        )
        assert await db.get_thread(thread_id) is None
        return
    assert await db.settle_pinned_thread_retirement(
        thread_id,
        token=retirement["token"],
        generation=retirement["generation"],
        final_status="ended",
    )
    assert (await db.get_thread(thread_id))["status"] == "ended"


@pytest.mark.asyncio
@pytest.mark.parametrize("permanent", [False, True], ids=["end", "delete"])
@pytest.mark.parametrize("status", ["failed", "provisioning", "ssh_unreachable"])
async def test_a_session_whose_vm_was_never_made_can_go(
    db, monkeypatch, status, permanent
):
    """Also when the orchestrator was stopped while it asked for the VM."""
    installation, thread_id, _generation, _agent = await _never_made(
        db, monkeypatch, "upgrade", status
    )

    assert await installation.prove(thread_id) == "proven"

    assert installation.cluster.disk(thread_id) is None
    assert await installation.clean_ups(thread_id) == [
        (legacy.LEGACY_VM_ABSENCE_CLEANUP_SOURCE, "completed", False),
        ("controller_rootdisk_delete", "deleted", True),
    ]
    await _end(db, installation, thread_id, permanent=permanent)


@pytest.mark.asyncio
@pytest.mark.parametrize("permanent", [False, True], ids=["end", "delete"])
async def test_a_vm_that_appears_late_goes_with_its_disk(db, monkeypatch, permanent):
    """The creation was slow, or its answer was lost. The machine stops only after a
    while."""
    installation, thread_id, generation, _agent = await _never_made(
        db, monkeypatch, "upgrade"
    )
    installation.cluster.make_vm(thread_id, generation)
    # Nothing is captured from a record that does not name its VM.
    begun = await db.begin_pinned_thread_retirement(thread_id, permanent=permanent)
    assert begun == {"state": "malformed", "reason": "legacy_vm_absence_unproven"}

    assert await installation.prove(thread_id) == "pending"
    assert "virtualmachines" in installation.cluster.deleted
    assert await installation.prove(thread_id) == "pending"

    installation.cluster.machines_stop()
    # The controller goes on by itself, every five seconds.
    await installation.controller._reconcile_workspace_cleanup_carriers()
    assert await installation.prove(thread_id) == "proven"
    assert installation.cluster.disk(thread_id) is None
    await _end(db, installation, thread_id, permanent=permanent)


@pytest.mark.asyncio
@pytest.mark.parametrize("earlier", ["a_try_that_failed", "a_vm"])
async def test_a_late_vm_of_a_second_try_goes_with_the_disk_of_its_template(
    db, monkeypatch, earlier
):
    """The default installation: no disk outlives its VM, and none has a mark."""
    monkeypatch.setattr(controller_module, "VM_PERSISTENT_ROOTDISK", False)
    monkeypatch.setenv("VM_PERSISTENT_ROOTDISK", "false")
    installation, thread_id, generation, _agent = await _never_made(
        db, monkeypatch, "upgrade"
    )
    await _had_a_vm(db, thread_id)
    if earlier == "a_vm":
        before = {"status": "deleted", "vm_uid": str(uuid4()), "rootdisk": None}
        await db.merge_thread_vm_context(thread_id, {"replaced_vm": before})
    installation.cluster.make_vm_with_its_disk(thread_id, generation)

    assert await installation.prove(thread_id) == "pending"
    assert "virtualmachines" in installation.cluster.deleted
    installation.cluster.machines_stop()
    await installation.controller._reconcile_workspace_cleanup_carriers()
    assert await installation.prove(thread_id) == "proven"

    assert installation.cluster.disk(thread_id) is None
    assert None not in [row[1] for row in await installation.clean_ups(thread_id)]
    if earlier == "a_try_that_failed":
        await _end(db, installation, thread_id, permanent=True)


@pytest.mark.asyncio
async def test_a_late_vm_that_took_an_older_disk_over_stays(db, monkeypatch):
    """KubeVirt gives the disk to the VM, and it would go with it."""
    installation, thread_id, generation, _agent = await _never_made(
        db, monkeypatch, "upgrade"
    )
    installation.cluster.make_vm_with_its_disk(thread_id, generation, found=True)

    assert await installation.prove(thread_id) == "held"

    assert installation.cluster.deleted == []
    assert installation.cluster.disk(thread_id) is not None


@pytest.mark.asyncio
@pytest.mark.parametrize("made_for", [None, "the-dv-before"])
@pytest.mark.parametrize("made_at", ["2026-12-24T07:00:00Z", "2026-12-24T08:00:05Z"])
async def test_a_late_vm_that_was_given_the_claim_of_somebody_stays(
    db, monkeypatch, caplog, made_for, made_at
):
    """The DataVolume is of this VM, and the files are not. A claim that was put
    back is as old as the moment when that was done, so its age says nothing.

    Waiting does not help here, and both logs say once what does."""
    monkeypatch.setattr(controller_module, "VM_PERSISTENT_ROOTDISK", False)
    monkeypatch.setenv("VM_PERSISTENT_ROOTDISK", "false")
    installation, thread_id, generation, _agent = await _never_made(
        db, monkeypatch, "upgrade"
    )
    cluster = installation.cluster
    cluster.make_vm_with_its_disk(thread_id, generation)
    volume = cluster.objects["datavolumes", f"agent-vm-{thread_id}-rootdisk"]
    volume["metadata"]["creationTimestamp"] = "2026-12-24T08:00:01Z"
    claim = cluster.put_claim_back(thread_id, made_for=made_for)
    claim["creationTimestamp"] = made_at

    for _ in range(2):
        assert await installation.prove(thread_id) == "held"

    assert cluster.deleted == []
    assert cluster.disk(thread_id)["metadata"]["uid"] == claim["uid"]
    said = [record.getMessage() for record in caplog.records]
    (why,) = [line for line in said if claim["uid"] in line]
    assert volume["metadata"]["uid"] in why and (made_for or "names none") in why
    (what,) = [line for line in said if "copy the files out" in line]
    assert thread_id in what

    # The operator has the files, and deletes the VM.
    cluster.operator_deletes_vm(thread_id)
    assert await installation.prove(thread_id) == "proven"
    await _end(db, installation, thread_id, permanent=made_for is None)


@pytest.mark.asyncio
async def test_a_lost_answer_is_asked_for_again(db, monkeypatch):
    installation, thread_id, _generation, _agent = await _never_made(
        db, monkeypatch, "upgrade"
    )
    installation.lose_answers = 1

    assert await installation.prove(thread_id) == "pending"
    assert installation.cluster.disk(thread_id) is None
    assert await installation.prove(thread_id) == "proven"

    assert None not in [row[1] for row in await installation.clean_ups(thread_id)]
    await _end(db, installation, thread_id, permanent=False)


async def _end_without_vm(db, thread_id, agent, *, permanent):
    """The same for a Session that never had one: only its agent is stopped."""
    thread = await db.get_thread(thread_id)
    assert "vm" not in _metadata(thread)
    retirement = await _begin_authorized(db, thread, permanent=permanent)
    assert await _source_free_receipt(db, thread, agent, retirement)
    if not permanent:
        assert await db.settle_pinned_thread_retirement(
            thread_id,
            token=retirement["token"],
            generation=retirement["generation"],
            final_status="ended",
        )
        assert (await db.get_thread(thread_id))["status"] == "ended"
        return
    assert await db.clear_pinned_retirement_physical_runtime_endpoint(
        thread_id,
        runtime_generation=retirement["generation"],
        retirement_token=retirement["token"],
        completed_quiescence_protocol="agent_runtime_zero_v1",
        expected_stopped_agent_pod_name=agent["hostname"],
        expected_stopped_agent_pod_uid=agent["pod_uid"],
    )
    await db.delete_thread(
        thread_id,
        expected_runtime_retirement_token=retirement["token"],
        expected_runtime_generation=retirement["generation"],
    )
    assert await db.get_thread(thread_id) is None


async def _another_clean_up(db, thread_id, source, outcome):
    """One that has no part in the proof. ``outcome`` None: it is still open."""
    return await db.fetchval(
        "INSERT INTO vm_workspace_cleanup_admissions(id,owner_kind,owner_id,pvc_uid,"
        "source,request_id,intent_digest,completed_at,outcome) VALUES("
        "gen_random_uuid(),'thread',$1,gen_random_uuid(),$2,gen_random_uuid(),"
        "'sha256:x',CASE WHEN $3::text IS NULL THEN NULL ELSE now() END,$3) "
        "RETURNING id",
        UUID(thread_id),
        source,
        outcome,
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("permanent", [False, True], ids=["end", "delete"])
@pytest.mark.parametrize("disk", ["made", "reserved", "gone_before"])
async def test_a_session_whose_first_vm_was_never_made_can_go(
    db, monkeypatch, disk, permanent
):
    """``reserved``: the creation was making its disk anew when it failed.
    ``gone_before``: an older version deleted it without an admission of its own,
    so only the controller's part is on record."""
    installation, thread_id, _generation, agent = await _never_made(
        db, monkeypatch, "first"
    )
    expected = [
        (legacy.LEGACY_VM_ABSENCE_CLEANUP_SOURCE, "completed", False),
        ("controller_rootdisk_delete", "deleted", True),
    ]
    if disk == "reserved":
        await _another_clean_up(db, thread_id, "controller_failed_dv_recreate", None)
        expected.insert(0, ("controller_failed_dv_recreate", "abandoned", False))
    if disk == "gone_before":
        for kind in ("datavolumes", "pvc"):
            del installation.cluster.objects[kind, f"agent-vm-{thread_id}-rootdisk"]
        await _another_clean_up(db, thread_id, "controller_rootdisk_delete", "deleted")
        expected = [("controller_rootdisk_delete", "deleted", False)]

    assert await installation.prove(thread_id) == "proven"

    assert installation.cluster.disk(thread_id) is None
    assert await installation.clean_ups(thread_id) == expected
    await _end_without_vm(db, thread_id, agent, permanent=permanent)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("source", "outcome"),
    [
        # Of a VM that was there.
        ("lifecycle_vm_delete", "completed"),
        ("controller_rootdisk_adopt", "adopted"),
        ("controller_failed_dv_recreate", "recreated"),
        # Still at work.
        ("controller_rootdisk_delete", None),
    ],
)
async def test_another_clean_up_speaks_against_the_proof(
    db, monkeypatch, source, outcome
):
    """PostgreSQL then does not take the Session for one without a VM, so the
    marker stays, and End answers 409 instead of beginning what cannot finish."""
    installation, thread_id, generation, agent = await _never_made(
        db, monkeypatch, "first"
    )
    thread = await db.get_thread(thread_id)

    async def none_absent():
        return await db.fetchval(
            "SELECT pinned_vm_bound_no_vm_obligations_absent($1,$2,$3,$4)",
            UUID(thread_id),
            thread["runtime_generation"],
            thread["agent_id"],
            agent["pod_uid"],
        )

    before = await none_absent()
    await _another_clean_up(db, thread_id, source, outcome)

    assert await installation.prove(thread_id) == "pending"

    assert (before, await none_absent()) == (True, False)
    thread = await db.get_thread(thread_id)
    assert _metadata(thread)["vm"]["provision_generation"] == generation
    assert thread["runtime_retirement_token"] is None


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "work",
    [
        "runs",
        "kept",
        "kept_and_its_resume_failed",
        "ended_by_an_older_version_and_its_resume_failed",
    ],
)
async def test_a_disk_with_work_on_it_never_goes_this_way(db, monkeypatch, work):
    """The record names the VM that ran. Once a new VM for its disk has failed,
    the record of today names none, and an older End did not say that it kept
    the disk. So the disk itself counts: which creation made it is on it, and
    the record of the VM before is carried along."""
    installation, thread_id, generation, _agent = await _never_made(
        db, monkeypatch, "upgrade"
    )
    disk = installation.cluster.disk(thread_id)["metadata"]["uid"]
    vm_uid = str(uuid4())
    await db.merge_thread_vm_context(
        thread_id,
        {
            "status": "ready",
            "error": None,
            "vm_uid": vm_uid,
            "_runtime_incarnation": vm_uid,
            "rootdisk_pvc_uid": disk,
            "identity_authenticated": True,
            "identity_provision_generation": generation,
        },
    )
    if work == "runs":
        # Even if somebody calls it failed.
        await db.merge_thread_vm_context(thread_id, {"status": "failed"})
    else:
        await _process_zero(db, thread_id, generation)
        kept = {} if work.startswith("ended") else {"rootdisk": "kept"}
        await db.merge_thread_vm_context(thread_id, {"status": "deleted", **kept})
    before = _metadata(await db.get_thread(thread_id))["vm"]
    failed = work.endswith("resume_failed")
    if failed:
        thread = await db.get_thread(thread_id)
        installation.provisioner._create_http = AsyncMock(return_value=False)
        assert not await installation.provisioner.create_thread_vm(
            thread_id,
            expected_runtime_generation=str(thread["runtime_generation"]),
            expected_vm_context=_metadata(thread)["vm"],
        )
        vm = _metadata(await db.get_thread(thread_id))["vm"]
        assert (vm["status"], vm["vm_uid"]) == ("failed", None)
        assert vm["provision_generation"] != generation

    # Also when the record changed only after End had read it, and whatever the
    # controller says about the disk.
    current = _metadata(await db.get_thread(thread_id))["vm"]["provision_generation"]
    for made_by in (generation, current, legacy.DISK_UNMARKED, None):
        permit = await legacy.admit_disk_of_absent_vm(
            VMWorkspaceRecoveryStore(db), thread_id, current, disk, made_by=made_by
        )
        assert (permit.allowed, permit.reason) == (
            False,
            legacy.DISK_STAYS if failed else "vm_record_changed",
        )

    assert await installation.prove(thread_id) == (
        "proven" if failed else "not_applicable"
    )

    assert installation.requests == (["GET", "DELETE", "GET"] if failed else [])
    assert installation.cluster.disk(thread_id)["metadata"]["uid"] == disk
    assert installation.cluster.deleted == []
    assert await installation.clean_ups(thread_id) == []
    if failed:
        # The next VM starts on this disk, and an End or a Delete knows it.
        after = _metadata(await db.get_thread(thread_id))["vm"]
        assert after == {
            key: value
            for key, value in {**before, "rootdisk": "kept"}.items()
            if key != ROOTDISK_FOUND_KEY
        }


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("mark", "made_after_s", "outcome"),
    [
        # Of a controller from before disks were marked.
        ("none", 5, "goes"),
        ("none", -50, "goes"),  # The clocks differ.
        # Of a VM the database does not know: it was restored, or somebody put
        # the disk there.
        ("none", -90, "stays"),
        ("none", None, "stays"),
        ("of_another_creation", 5, "stays"),
        ("of_this_creation_and_the_claim_was_put_back", 5, "stays"),
        ("none_and_the_claim_was_put_back", 5, "stays"),
        ("unreadable", 5, "unclear"),
        ("of_this_creation_and_the_claim_unreadable", 5, "unclear"),
    ],
)
@pytest.mark.parametrize("polled", [False, True])
@pytest.mark.parametrize("earlier_try", [False, True])
async def test_whose_disk_it_is_when_the_record_names_no_vm(
    db, monkeypatch, mark, made_after_s, outcome, polled, earlier_try
):
    installation, thread_id, generation, _agent = await _never_made(
        db, monkeypatch, "upgrade"
    )
    if earlier_try:
        await _had_a_vm(db, thread_id)
    started = datetime(2026, 12, 24, 8, tzinfo=timezone.utc)
    await db.merge_thread_vm_context(
        thread_id,
        {
            "provisioned_at": started.timestamp() + (1800 if polled else 0),
            "golden_wait_started_at": started.timestamp() if polled else None,
        },
    )
    cluster = installation.cluster
    if mark.endswith("put_back"):
        cluster.put_claim_back(thread_id)
    disk = cluster.disk(thread_id)["metadata"]["uid"]
    volume = cluster.objects["datavolumes", f"agent-vm-{thread_id}-rootdisk"]
    if not mark.startswith("of_this_creation"):
        volume["metadata"]["annotations"] = (
            {controller_module._PROVISION_GENERATION_ANNOTATION: str(uuid4())}
            if mark == "of_another_creation"
            else {}
        )
    if made_after_s is not None:
        made = started + timedelta(seconds=made_after_s)
        volume["metadata"]["creationTimestamp"] = made.strftime("%Y-%m-%dT%H:%M:%SZ")
    if mark == "unreadable":
        installation.controller._get_dv = AsyncMock(side_effect=TimeoutError)
    elif mark.endswith("unreadable"):
        read = cluster.read_namespaced_persistent_volume_claim
        monkeypatch.setattr(
            cluster,
            "read_namespaced_persistent_volume_claim",
            Mock(side_effect=[read(name=volume["metadata"]["name"]), TimeoutError]),
        )

    answer = await installation.prove(thread_id)

    vm = _metadata(await db.get_thread(thread_id)).get("vm")
    if outcome == "goes":
        assert (answer, cluster.disk(thread_id), vm) == ("proven", None, None)
        return
    assert cluster.disk(thread_id)["metadata"]["uid"] == disk
    if outcome == "stays":
        assert answer == "proven"
        assert (vm["status"], vm["rootdisk"]) == ("deleted", "kept")
    else:
        assert (answer, vm["status"]) == ("pending", "retiring_process_zero")
        assert installation.requests == ["GET"]


async def _had_a_vm(db, thread_id):
    """An earlier VM, or a try to make one, is proven gone."""
    await db.execute(
        "INSERT INTO managed_repository_process_zero_receipts "
        "(owner_kind,owner_id,scope,provisioner,runtime_incarnation) "
        "VALUES ('thread',$1,'vm','vm',$2)",
        UUID(thread_id),
        str(uuid4()),
    )


async def _process_zero(db, thread_id, generation):
    receipt = {
        "owner_kind": "thread",
        "scope": "vm",
        "provisioner": "vm",
        "runtime_incarnation": generation,
    }
    assert await db.claim_managed_repository_workspace_retirement(thread_id, **receipt)
    assert await db.record_managed_repository_workspace_process_zero(
        thread_id, **receipt
    )
