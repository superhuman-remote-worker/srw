"""A Session whose VM's disk was kept survives a VM creation that fails.

It can be resumed, ended and deleted afterwards as before the attempt, on real
PostgreSQL. The reaper, End and Delete, the provisioner, the controller's HTTP
handlers and the route by which the controller asks are the real ones.
Kubernetes is faked, and so is the controller while the first VM still runs.
"""
# ruff: noqa: F811 -- imported pytest fixtures and their parameter names

from __future__ import annotations

import asyncio
import json
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import UUID, uuid4

import httpx
import pytest
from fastapi import FastAPI
from kubernetes.client.exceptions import ApiException

from orchestrator.routers import sessions
from orchestrator.services import session_provisioner
from orchestrator.services import vm_thread_legacy_absence as legacy
from orchestrator.services.session_provisioner import ensure_session_workspace
from orchestrator.services.workspace_suspension import WorkspaceSuspensionService
from shared.pinned_vm_creation_retirement import failed_vm_generation
from tests.test_session_vm_disk_goes_only_by_delete_real_postgres import (
    _retire,
    _ticks,
)
from tests.test_sessions_router_prepare import _install_fake_auth, _Ports
from tests.test_used_vm_disk_not_replaced_real_postgres import Hosting
from tests.test_vm_lifecycle_cleanup_real_postgres import (
    ControllerFake,
    _build,
    _schema_applied,  # noqa: F401
    _session,
    controller_settings,  # noqa: F401
    db as _db_fixture,
    pg_dsn,  # noqa: F401
    postgres_db_fixture,  # noqa: F401
    profiled_idle_image_policy,  # noqa: F401
)

db = _db_fixture

#: Taken before a test points ``httpx.AsyncClient`` at its VM controller.
BrowserClient = httpx.AsyncClient

REFUSED = ["template", "vm", "answer_lost", "never_sent", "disk"]
IDENTITY = ("provision_generation", "vm_uid", "rootdisk_pvc_uid")


class Session(Hosting):
    """One Session on this installation, and what a person does with it."""

    refuses = None

    def suspension(self):
        service = WorkspaceSuspensionService()
        service.connect(
            db=self.db,
            snapshot_service=SimpleNamespace(is_available=True),
            container_provisioner=None,
            vm_provisioner=self.provisioner,
        )
        return service

    async def _controller_answers(self, request):
        if request.method == "POST" and self.refuses is not None:
            if self.refuses == "never_sent":
                self.requests.append("POST")
                raise httpx.ConnectError("no controller", request=request)
            await super()._controller_answers(request)
            raise httpx.ReadTimeout("the answer was lost", request=request)
        return await super()._controller_answers(request)

    def breaks(self, how):
        """From now on no creation works. Returns what repairs it."""
        cluster = self.cluster
        if how == "template":

            def broken(*_args, **_kwargs):
                raise ValueError("the template is broken")

            self.controller.render_template = broken
        elif how in {"vm", "answer_lost"}:
            make = cluster.create_namespaced_custom_object

            def refuse(*, plural, **kwargs):
                if plural == "virtualmachines":
                    raise ApiException(status=422, reason="refused by a webhook")
                return make(plural=plural, **kwargs)

            cluster.create_namespaced_custom_object = refuse
        elif how == "disk":
            cluster.volume_lost(self.owner)
        if how in {"never_sent", "answer_lost"}:
            self.refuses = how

        def repaired():
            vars(self.controller).pop("render_template", None)
            vars(cluster).pop("create_namespaced_custom_object", None)
            self.refuses = None
            if how == "disk":
                cluster.volume_is_back(self.owner)

        return repaired

    def the_disk_vanishes(self):
        for kind in ("datavolumes", "pvc"):
            self.cluster.objects.pop((kind, f"agent-vm-{self.owner}-rootdisk"), None)

    async def swept(self):
        """One pass of the sweep, once a minute."""
        await session_provisioner.reconcile_session_workspaces(
            db=self.db, provisioner=SimpleNamespace(), suspension=self.suspension()
        )
        return await self.record()

    async def opens(self):
        """What a person's Resume does, and opening the Session again."""
        thread = await self.db.get_thread(self.owner)
        if thread["status"] == "ended":
            assert await self.db.resume_thread(self.owner)
            await self.db.execute(
                "UPDATE threads SET metadata=jsonb_set(metadata,'{config_override}',"
                '\'{"workspace":{"backend":"vm"}}\') WHERE id=$1',
                UUID(self.owner),
            )
        await ensure_session_workspace(
            self.owner,
            db=self.db,
            provisioner=SimpleNamespace(),
            suspension=self.suspension(),
        )
        return await self.record()

    async def ends(self, *, permanent=False):
        """End, or Delete: first the proof, then the rest."""
        if failed_vm_generation(await self.record()) is not None:
            assert await self.prove(self.owner) == "proven"
        retirement = await _retire(
            self.db, self.provisioner, self.owner, permanent=permanent
        )
        ids = {"token": retirement["token"], "generation": retirement["generation"]}
        if not permanent:
            assert await self.db.settle_pinned_thread_retirement(
                self.owner, **ids, final_status="ended"
            )
            assert (await self.db.get_thread(self.owner))["status"] == "ended"
            return
        await self.db.delete_thread(
            self.owner,
            expected_runtime_retirement_token=ids["token"],
            expected_runtime_generation=ids["generation"],
        )
        assert await self.db.get_thread(self.owner) is None

    async def controller_goes_on(self):
        """One pass of the loop of the controller, the first of a minute."""
        self.controller._shutdown = asyncio.Event()

        async def once():
            self.controller._shutdown.set()

        self.controller._workspace_preparation = lambda: SimpleNamespace(reconcile=once)
        await self.controller._preparation_loop()

    def runs(self, vm, disk):
        """Its VM was made, on this disk."""
        assert (vm["status"], vm["rootdisk_pvc_uid"]) == ("created", disk)
        assert vm["error_code"] is None
        assert vm["vm_uid"]
        assert ("virtualmachines", f"agent-vm-{self.owner}") in self.cluster.objects
        assert self.disk_uid == disk

    def asleep(self, vm, before):
        """The record is the one from before the attempt."""
        assert (vm["status"], vm["rootdisk"]) == ("deleted", "kept")
        assert {key: vm[key] for key in IDENTITY} == {
            key: before[key] for key in IDENTITY
        }
        assert vm.get("replaced_vm") is None


@pytest.fixture(autouse=True)
def no_wait(monkeypatch):
    """The replay window of a create request has passed."""
    monkeypatch.setattr(legacy, "LEGACY_VM_ABSENCE_SETTLE_DELAY_SECONDS", 0)


async def _kept_by_the_reaper(db, monkeypatch):
    """An ended Session whose VM the reaper freed. Its disk is there."""
    thread, identity = await _session(db)
    fake = ControllerFake(identity)
    _manager, reconciler, _saves = _build(db, fake)
    await _ticks(reconciler, 3)
    assert fake.disk_present and not fake.vm_present
    session = Session(db, monkeypatch, "thread", thread, identity["pvc_uid"])
    before = await session.record()
    assert (before["status"], before["rootdisk"]) == ("deleted", "kept")
    return session, before


async def _failed(session, disk):
    vm = await session.record()
    assert vm["status"] == "failed" and vm["vm_uid"] is None
    assert session.disk_uid == disk
    return vm


# --- after a creation that failed --------------------------------------------


@pytest.mark.asyncio
@pytest.mark.parametrize("how", [how for how in REFUSED if how != "disk"])
async def test_it_can_be_resumed(db, monkeypatch, how):
    """Twice in a row, and the third time it works."""
    session, before = await _kept_by_the_reaper(db, monkeypatch)
    disk = session.disk_uid
    repaired = session.breaks(how)

    generations = set()
    for _ in range(2):
        await session.opens()
        generations.add((await _failed(session, disk))["provision_generation"])
    assert len(generations) == 2
    repaired()

    session.runs(await session.opens(), disk)
    assert await session.db.get_thread(session.owner)
    # Nothing stays open that would hold the next End, neither here nor in the
    # controller's own notes.
    assert all(done for _s, done, _c in await session.clean_ups(session.owner))
    assert not await session.controller._list_workspace_cleanup_carriers()


async def _prepared(session, monkeypatch):
    """What the browser does when the Session is opened: the real route and its
    work, which starts an agent (faked) and asks for the workspace."""
    thread = await session.db.get_thread(session.owner)
    _install_fake_auth(monkeypatch, user_id=str(thread["user_id"]))
    works, agents = [], AsyncMock()
    monkeypatch.setattr(sessions, "_schedule_prepare_task", works.append)
    monkeypatch.setattr(sessions, "_provision_agent_for_thread", agents)
    monkeypatch.setattr(sessions, "wait_for_binding", AsyncMock(return_value=False))
    asked = asyncio.Event()

    async def ensure(thread_id, *, db, expected_runtime_generation, **_):
        await ensure_session_workspace(
            thread_id,
            db=db,
            provisioner=SimpleNamespace(),
            suspension=session.suspension(),
            expected_runtime_generation=expected_runtime_generation,
        )
        asked.set()

    ports = _Ports(session.db)
    ports.ensure_session_workspace = ensure
    app = FastAPI()
    app.state.sessions_dependencies_factory = lambda: ports.dependencies
    app.include_router(sessions.router)
    async with BrowserClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        answer = await client.post(
            f"/api/sessions/{session.owner}/prepare", json={"config_override": {}}
        )
    for work in works:
        await work
        await asyncio.wait_for(asked.wait(), 10)
        agents.assert_awaited_once()
    return answer


@pytest.mark.asyncio
@pytest.mark.parametrize("how", REFUSED)
async def test_opening_it_in_the_browser_asks_for_the_next_vm(db, monkeypatch, how):
    """One failed start is no reason to end it. A disk that the controller
    refused is not asked for again by that; the Session says that it is held."""
    session, _before = await _kept_by_the_reaper(db, monkeypatch)
    disk = session.disk_uid
    repaired = session.breaks(how)
    await session.opens()
    failed, asked = await _failed(session, disk), session.requests.count("POST")
    repaired()

    answer = await _prepared(session, monkeypatch)

    assert (answer.status_code, answer.json()["state"]) == (202, "provisioning")
    if how == "disk":
        assert failed["error_code"] == "disk_unusable"
        assert session.requests.count("POST") == asked
        assert await _failed(session, disk) == failed
        return
    session.runs(await session.record(), disk)


@pytest.mark.asyncio
async def test_the_sweep_asks_for_the_next_vm_ever_later(db, monkeypatch):
    """No VM can be made for an open Session. A person who opens it asks at once."""
    session, before = await _kept_by_the_reaper(db, monkeypatch)
    monkeypatch.setattr(session_provisioner, "_vm_pauses", {})
    clock = SimpleNamespace(now=0.0)
    monkeypatch.setattr(
        session_provisioner, "time", SimpleNamespace(monotonic=lambda: clock.now)
    )
    repaired = session.breaks("vm")
    assert (await session.opens())["status"] == "failed"
    await db.execute(
        "UPDATE threads SET status='active',metadata=jsonb_set(metadata,"
        "'{workspace_container}','{\"repo_name\":\"a\"}')"
    )

    asked = []
    for minute in range(6 * 60):
        clock.now = 60.0 * minute
        posts = session.requests.count("POST")
        await session.swept()
        if session.requests.count("POST") > posts:
            asked.append(minute)
    assert [later - now for now, later in zip(asked, asked[1:])] == [
        *(3, 5, 9, 17, 33),
        *(61, 61, 61, 61),
    ]

    session.asleep(await session.swept(), before)
    assert (await session.opens())["status"] == "failed"
    repaired()
    vm = await session.opens()
    session.runs(vm, before["rootdisk_pvc_uid"])


@pytest.mark.asyncio
@pytest.mark.parametrize("how", REFUSED)
async def test_it_can_be_ended_and_resumed(db, monkeypatch, how):
    session, before = await _kept_by_the_reaper(db, monkeypatch)
    disk = session.disk_uid
    repaired = session.breaks(how)

    for _ in range(2):
        await session.opens()
        await _failed(session, disk)
        await session.ends()
        session.asleep(await session.record(), before)
        assert session.disk_uid == disk
    repaired()

    session.runs(await session.opens(), disk)


@pytest.mark.asyncio
@pytest.mark.parametrize("ended_first", [False, True])
@pytest.mark.parametrize("how", REFUSED)
async def test_it_can_be_deleted(db, monkeypatch, how, ended_first):
    session, _before = await _kept_by_the_reaper(db, monkeypatch)
    disk = session.disk_uid
    session.breaks(how)
    await session.opens()
    await _failed(session, disk)
    if ended_first:
        await session.ends()

    await session.ends(permanent=True)

    assert session.disk_uid is None
    assert all(done for _s, done, _c in await session.clean_ups(session.owner))
    await session.controller_goes_on()
    assert not await session.controller._list_workspace_cleanup_carriers()


@pytest.mark.asyncio
async def test_the_note_of_a_creation_that_was_not_given_up_stays(db, monkeypatch):
    session, _before = await _kept_by_the_reaper(db, monkeypatch)
    session.breaks("vm")
    await session.opens()

    await session.controller_goes_on()
    (note,) = await session.controller._list_workspace_cleanup_carriers()
    assert note["source"] == "controller_rootdisk_adopt"

    # Nor is one looked at while a creation works with it.
    assert await session.prove(session.owner) == "proven"
    async with session.controller._workspace_lifecycle(session.owner):
        await asyncio.wait_for(
            asyncio.create_task(session.controller_goes_on()), timeout=5
        )
    assert await session.controller._list_workspace_cleanup_carriers() == (note,)
    await session.controller_goes_on()
    assert not await session.controller._list_workspace_cleanup_carriers()


@pytest.mark.asyncio
@pytest.mark.parametrize("then", ["resume", "end", "delete"])
async def test_a_vm_that_appears_late_goes_and_the_disk_stays(db, monkeypatch, then):
    session, before = await _kept_by_the_reaper(db, monkeypatch)
    disk = session.disk_uid
    repaired = session.breaks("never_sent")
    await session.opens()
    generation = (await _failed(session, disk))["provision_generation"]
    repaired()
    session.cluster.make_vm(session.owner, generation)

    assert await session.prove(session.owner) == "pending"
    assert "virtualmachines" in session.cluster.deleted
    # Its machine still writes to the disk.
    assert await session.prove(session.owner) == "pending"
    session.cluster.machines_stop()
    assert session.disk_uid == disk

    if then == "resume":
        session.runs(await session.opens(), disk)
        return
    await session.ends(permanent=then == "delete")
    assert session.disk_uid == (disk if then == "end" else None)
    if then == "end":
        session.asleep(await session.record(), before)


@pytest.mark.asyncio
async def test_a_late_vm_that_would_take_the_disk_along_is_not_deleted(
    db, monkeypatch, caplog
):
    session, _before = await _kept_by_the_reaper(db, monkeypatch)
    disk = session.disk_uid
    session.breaks("never_sent")
    await session.opens()
    generation = (await _failed(session, disk))["provision_generation"]
    session.cluster.make_vm(session.owner, generation)
    name = f"agent-vm-{session.owner}"
    vm = session.cluster.objects["virtualmachines", name]
    session.cluster.objects["datavolumes", name + "-rootdisk"]["metadata"][
        "ownerReferences"
    ] = [{"kind": "VirtualMachine", "name": name, "uid": vm["metadata"]["uid"]}]

    assert await session.prove(session.owner) == "held"

    assert session.cluster.deleted == [] and session.disk_uid == disk
    assert "its disk may go with it" in caplog.text


@pytest.mark.asyncio
async def test_a_refused_disk_is_not_asked_for_again_by_itself(db, monkeypatch):
    session, _before = await _kept_by_the_reaper(db, monkeypatch)
    session.breaks("disk")
    await session.opens()
    asked = list(session.requests)

    vm = await session.opens()

    assert (vm["status"], vm["error_code"]) == ("failed", "disk_unusable")
    assert session.requests == asked


@pytest.mark.asyncio
@pytest.mark.parametrize("step", ["claimed", "deleted", "receipt"])
async def test_a_stop_of_the_orchestrator_in_between_changes_nothing(
    db, monkeypatch, step
):
    session, before = await _kept_by_the_reaper(db, monkeypatch)
    disk = session.disk_uid
    session.breaks("vm")
    await session.opens()
    await _failed(session, disk)
    target, name = {
        "claimed": (session.provisioner, "prove_legacy_vm_absent"),
        "deleted": (session.provisioner, "_delete_vm_with_identity"),
        "receipt": (legacy, "_put_back"),
    }[step]
    real = getattr(target, name)

    async def killed(*args, **kwargs):
        if step == "deleted":
            await real(*args, **kwargs)
        raise RuntimeError("killed")

    with monkeypatch.context() as once:
        once.setattr(target, name, killed)
        with pytest.raises(RuntimeError, match="killed"):
            await session.prove(session.owner)

    await session.ends()

    session.asleep(await session.record(), before)
    assert session.disk_uid == disk


@pytest.mark.asyncio
async def test_two_orchestrators_at_once(db, monkeypatch):
    """Both prove it, one puts the record back, and nobody touches the disk."""
    session, before = await _kept_by_the_reaper(db, monkeypatch)
    disk = session.disk_uid
    session.breaks("vm")
    await session.opens()
    await _failed(session, disk)

    answers = await asyncio.gather(
        session.prove(session.owner), session.prove(session.owner)
    )

    assert "proven" in answers
    session.asleep(await session.record(), before)
    assert session.disk_uid == disk


@pytest.mark.asyncio
async def test_a_slow_proof_leaves_the_next_creation_its_disk(db, monkeypatch):
    """The other orchestrator was faster, and the next VM is being made."""
    session, _before = await _kept_by_the_reaper(db, monkeypatch)
    session.breaks("vm")
    await session.opens()
    real = legacy.complete_clean_up_of_absent_vm

    async def slow(*args, **kwargs):
        monkeypatch.setattr(legacy, "complete_clean_up_of_absent_vm", real)
        assert await session.prove(session.owner) == "proven"
        await session.opens()
        await real(*args, **kwargs)

    monkeypatch.setattr(legacy, "complete_clean_up_of_absent_vm", slow)

    assert await session.prove(session.owner) == "pending"

    assert [
        outcome
        for source, outcome, _child in await session.clean_ups(session.owner)
        if source == "controller_rootdisk_adopt"
    ] == ["abandoned", None]


# --- what a soft End says about the disk -------------------------------------


async def _ended_by_a_person(db, monkeypatch):
    """A Session whose VM ran, ended by its owner while creation is not durable."""
    thread, identity = await _session(db, "active")
    fake = ControllerFake(identity)
    fake.connect(db)
    retirement = await _retire(db, fake, thread, permanent=False)
    assert fake.disk_present and not fake.vm_present
    assert await db.settle_pinned_thread_retirement(
        str(thread),
        token=retirement["token"],
        generation=retirement["generation"],
        final_status="ended",
    )
    return Session(db, monkeypatch, "thread", thread, identity["pvc_uid"])


@pytest.mark.asyncio
async def test_a_soft_end_says_that_the_disk_was_kept(db, monkeypatch):
    session = await _ended_by_a_person(db, monkeypatch)

    vm = await session.record()

    assert (vm["status"], vm["rootdisk"]) == ("deleted", "kept")
    # F46: so a Resume brings a VM, on this disk.
    session.runs(await session.opens(), vm["rootdisk_pvc_uid"])


@pytest.mark.asyncio
async def test_a_soft_end_does_not_say_it_of_a_disk_that_went_with_its_vm(
    db, monkeypatch
):
    thread, identity = await _session(db, "active")
    fake = ControllerFake(identity)
    fake.owns_disk = True
    fake.connect(db)

    await _retire(db, fake, thread, permanent=False)

    assert not fake.disk_present
    metadata = (await db.get_thread(str(thread)))["metadata"]
    metadata = json.loads(metadata) if isinstance(metadata, str) else metadata
    assert metadata["vm"]["status"] == "deleted"
    assert metadata["vm"].get("rootdisk") is None


@pytest.mark.asyncio
@pytest.mark.parametrize("then", ["end", "delete", "resume"])
async def test_a_disk_an_older_end_said_nothing_about_stays(db, monkeypatch, then):
    """An older version ended it, and the creation of the next VM failed."""
    session = await _ended_by_a_person(db, monkeypatch)
    disk = session.disk_uid
    vm = await session.record()
    del vm["rootdisk"]
    await db.execute(
        "UPDATE threads SET metadata=metadata||$2::jsonb WHERE id=$1",
        UUID(session.owner),
        json.dumps({"vm": vm}),
    )
    assert await db.resume_thread(session.owner)
    repaired = session.breaks("vm")
    assert not await session.start()
    await _failed(session, disk)

    assert await session.prove(session.owner) == "proven"

    session.asleep(await session.record(), vm)
    assert session.disk_uid == disk
    repaired()
    if then == "resume":
        session.runs(await session.opens(), disk)
        return
    await session.ends(permanent=then == "delete")
    assert session.disk_uid == (disk if then == "end" else None)


@pytest.mark.asyncio
@pytest.mark.parametrize("kept", [True, False], ids=["kept", "unmarked"])
@pytest.mark.parametrize("stamp", ["none", "of_the_vm_before"])
async def test_a_failed_record_of_an_older_version_keeps_the_disk(
    db, monkeypatch, kept, stamp
):
    """It names neither the VM before nor its disk. Who made the disk decides,
    and the Session gets a VM on it again."""
    session, before = await _kept_by_the_reaper(db, monkeypatch)
    disk = session.disk_uid
    repaired = session.breaks("never_sent")
    await session.opens()
    vm = await _failed(session, disk)
    for key in ("replaced_vm", "previous_rootdisk", *(() if kept else ("rootdisk",))):
        vm.pop(key, None)
    await db.execute(
        "UPDATE threads SET metadata=jsonb_set(metadata,'{vm}',$2::jsonb) WHERE id=$1",
        UUID(session.owner),
        json.dumps(vm),
    )
    volume = session.cluster.objects[
        "datavolumes", f"agent-vm-{session.owner}-rootdisk"
    ]
    volume["metadata"]["annotations"] = (
        {"srw.io/provision-generation": before["provision_generation"]}
        if stamp == "of_the_vm_before"
        else {}
    )
    repaired()

    assert await session.prove(session.owner) == "proven"

    assert session.disk_uid == disk
    session.runs(await session.opens(), disk)


# --- a disk that the failed creation made ------------------------------------


@pytest.mark.asyncio
@pytest.mark.parametrize("then", [["end"], ["delete"], ["end", "delete"]])
@pytest.mark.parametrize("disk", ["good", "lost"])
async def test_a_record_that_names_no_vm_can_be_ended_and_deleted(
    db, monkeypatch, disk, then
):
    """Nor has the Session one: each start fails, on a lost disk for good."""
    session, before = await _kept_by_the_reaper(db, monkeypatch)
    uid = session.disk_uid
    repaired = session.breaks("disk" if disk == "lost" else "vm")
    for older in (True, False):
        await session.opens()
        vm = await _failed(session, uid)
        if older:
            for key in ("replaced_vm", "previous_rootdisk", "rootdisk"):
                vm.pop(key, None)
            await db.execute(
                "UPDATE threads SET metadata=jsonb_set(metadata,'{vm}',$2::jsonb) "
                "WHERE id=$1",
                UUID(session.owner),
                json.dumps(vm),
            )
        assert await session.prove(session.owner) == "proven"
        assert session.disk_uid == uid

    if "end" in then:
        await session.ends()
        assert session.disk_uid == uid
        assert (await session.record())["rootdisk"] == "kept"
    if "delete" in then:
        await session.ends(permanent=True)
        assert session.disk_uid is None
        assert all(done for _s, done, _c in await session.clean_ups(session.owner))
        return
    repaired()
    session.runs(await session.opens(), uid)


@pytest.mark.asyncio
async def test_such_a_record_without_the_proof_ends_nothing(db, monkeypatch):
    """PostgreSQL refuses to write it today. It did not always."""
    session, before = await _kept_by_the_reaper(db, monkeypatch)
    vm = {
        "status": "deleted",
        "rootdisk": "kept",
        "rootdisk_pvc_uid": before["rootdisk_pvc_uid"],
        "provision_generation": str(uuid4()),
    }
    async with db.acquire() as conn, conn.transaction():
        await conn.execute("SET LOCAL session_replication_role=replica")
        await conn.execute(
            "UPDATE threads SET metadata=jsonb_set(metadata,'{vm}',$2::jsonb) "
            "WHERE id=$1",
            UUID(session.owner),
            json.dumps(vm),
        )

    with pytest.raises(AssertionError, match="physical_runtime_identity_malformed"):
        await session.ends(permanent=True)

    assert session.disk_uid == before["rootdisk_pvc_uid"]


@pytest.mark.asyncio
async def test_an_empty_disk_that_the_failed_creation_made_goes(db, monkeypatch):
    """The kept disk vanished after SRW had seen it, and this creation made a new
    one. When it is gone before, none is made: ``test_missing_vm_disk_real_postgres``."""
    session, before = await _kept_by_the_reaper(db, monkeypatch)
    session.meanwhile = session.the_disk_vanishes
    session.breaks("vm")
    await session.opens()
    made = session.disk_uid
    assert made not in {None, before["rootdisk_pvc_uid"]}

    assert await session.prove(session.owner) == "proven"

    assert session.disk_uid is None
    session.asleep(await session.record(), before)


@pytest.mark.asyncio
@pytest.mark.parametrize("then", ["resume", "end", "delete"])
async def test_files_put_back_under_the_disk_of_a_failed_creation_stay(
    db, monkeypatch, then
):
    """The disk itself names that creation, and no VM has run on them. Whole Deletes:
    ``test_session_delete_leaves_a_found_disk_real_postgres``."""
    session, before = await _kept_by_the_reaper(db, monkeypatch)
    session.meanwhile = session.the_disk_vanishes
    repaired = session.breaks("vm")
    await session.opens()
    made = session.disk_uid
    assert made not in {None, before["rootdisk_pvc_uid"]}
    session.cluster.put_claim_back(session.owner)
    files = session.disk_uid

    assert await session.prove(session.owner) == "proven"

    assert session.disk_uid == files
    vm = await session.record()
    assert (vm["rootdisk"], vm["rootdisk_pvc_uid"]) == ("kept", files)
    repaired()
    if then == "resume":
        session.runs(await session.opens(), files)
        return
    await session.ends(permanent=then == "delete")
    assert session.disk_uid == files


@pytest.mark.asyncio
async def test_a_disk_carries_the_creation_that_made_it(db, monkeypatch):
    thread, _identity = await _session(db, "created")
    session = Session(db, monkeypatch, "thread", thread)
    generation = str(uuid4())
    await session.controller._do_create(
        {
            "job_id": session.owner,
            "entity_type": "thread",
            "provision_generation": generation,
        }
    )

    volume = session.cluster.objects[
        "datavolumes", f"agent-vm-{session.owner}-rootdisk"
    ]
    assert (
        volume["metadata"]["annotations"]["srw.io/provision-generation"] == generation
    )
    answer = await session.controller._do_status(
        session.owner, provision_generation=generation, exact_absence=True
    )
    assert answer["rootdisk_made_by"] == generation
