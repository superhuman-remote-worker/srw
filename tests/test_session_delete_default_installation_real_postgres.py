"""A permanent Delete of a Session where no disk outlives its VM.

That is the installation as the chart makes it (``persistentRootdisk`` off): KubeVirt
makes the disk from the VM's own template, and it goes when the VM goes. Its second
VM gets a second disk, so the disk that the record of the Session still knows from
the first one says nothing. The VM did not boot: nobody has reached it, and its guest
does not answer.

Real: PostgreSQL, the End flow that the route calls, the orchestrator and the
controller, signed answers included. Faked: the Kubernetes API.
"""
# ruff: noqa: F811 -- imported pytest fixtures and their parameter names

from __future__ import annotations

from functools import partial
import logging
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import UUID, uuid4

import httpx
import pytest
from fastapi import HTTPException

from orchestrator.services import (
    account_retirement,
    session_vm_disk_delete,
    thread_config_update,
)
from orchestrator.services import vm_provisioner as vm_module
from orchestrator.services.vm_thread_legacy_absence import VM_TAKES_DISK_ALONG_MESSAGE
from orchestrator.services.vm_workspace_recovery_store import VMWorkspaceRecoveryStore
from tests.test_session_delete_leaves_a_found_disk_real_postgres import (
    AFTER_THE_LAST_QUESTION,
    DELETED,
    Home,
    _home,
    db,  # noqa: F401
    no_wait,  # noqa: F401
)
from tests.test_used_vm_disk_not_replaced_real_postgres import Cluster
from tests.test_vm_lifecycle_cleanup_real_postgres import (
    _schema_applied,  # noqa: F401
    controller_settings,  # noqa: F401
    pg_dsn,  # noqa: F401
    postgres_db_fixture,  # noqa: F401
    profiled_idle_image_policy,  # noqa: F401
)
from vm_controller import controller as controller_module

SETTLE_S = vm_module.STOP_WITHOUT_GUEST_SETTLE_S
STILL_GOING = (503, "pinned_retirement_retry_pending")
NEEDS_HELP = (409, "vm_stop_needs_help")


class KubeVirt(Cluster):
    """The namespace, where a VM brings its disk along and has a machine."""

    NODE = {
        "metadata": {"name": "node-a", "uid": str(uuid4())},
        "status": {
            "conditions": [
                {
                    "type": "Ready",
                    "status": "True",
                    "lastTransitionTime": "2026-01-01T00:00:00Z",
                }
            ]
        },
    }

    def read_node(self, name, **_kwargs):
        assert name == "node-a"
        return self.NODE

    def create_namespaced_custom_object(self, *, plural, body, **kwargs):
        vm = super().create_namespaced_custom_object(plural=plural, body=body, **kwargs)
        if plural != "virtualmachines":
            return vm
        name = vm["metadata"]["name"]
        machine = self.put("virtualmachineinstances", name)
        launcher = self.put(
            "pod",
            "virt-launcher-" + name,
            owned_by=("VirtualMachineInstance", machine["metadata"]["uid"]),
        )
        launcher["spec"]["nodeName"] = "node-a"
        return vm

    def make_its_disks(self, vm, spec):
        disk = f"{vm['name']}-rootdisk"
        claim = self.objects.get(("pvc", disk))
        super().make_its_disks(vm, spec)
        volume = self.objects["datavolumes", disk]
        volume["status"]["phase"] = "Succeeded"
        if claim:
            # CDI gives a claim that it finds to the DataVolume of its name.
            (owner,) = claim["metadata"].setdefault(
                "ownerReferences",
                [
                    {
                        "apiVersion": "cdi.kubevirt.io/v1beta1",
                        "kind": "DataVolume",
                        "name": disk,
                        "controller": True,
                    }
                ],
            )
            owner["uid"] = volume["metadata"]["uid"]
            self.objects["pvc", disk] = claim


class Default(Home):
    """The Session of a person on the default installation."""

    monkeypatch = None

    def the_guest(self, *, answers):
        """Whether the processes in the VM can be stopped over SSH."""
        self.monkeypatch.setattr(
            vm_module,
            "retire_managed_repository_processes",
            AsyncMock(return_value=answers),
        )

    @property
    def vm_there(self):
        return ("virtualmachines", f"agent-vm-{self.owner}") in self.cluster.objects

    async def gets_a_vm(self):
        """Resume, if it was ended, and an upgrade to a VM."""
        if (await self.db.get_thread(self.owner))["status"] == "ended":
            assert await self.db.resume_thread(self.owner)
        assert await self.start()
        self.runs(await self.record(), self.disk_uid)
        # The check whether it is ready sees its machine.
        await self.provisioner.query_status(self.owner, entity_type="thread")

    def files_are_put_back(self):
        """Somebody applies a claim from a backup, without its DataVolume. It names
        no owner: Kubernetes deletes one whose owner is gone."""
        volume = self.cluster.put(
            "datavolumes", self.claim, owner=self.owner, generation=str(uuid4())
        )
        self.cluster.make_claim(volume)
        del self.cluster.put_claim_back(self.owner)["ownerReferences"]
        del self.cluster.objects["datavolumes", self.claim]

    async def its_vm_boots(self, *, seen=True):
        """``seen``: SRW has reached it over SSH."""
        reached = {
            "ssh_host": "10.42.0.91",
            "ssh_port": 22,
            "ssh_host_key_fingerprint": "SHA256:" + "A" * 43,
            "ssh_verified_at": "2026-12-24T09:00:00+00:00" if seen else None,
        }
        await self.writes(await self.record() | reached)
        self.the_guest(answers=True)

    async def time_passes(self):
        """Until the node of a VM that was deleted has said that nothing of it runs."""
        self.cluster.machines_stop()
        await self.db.execute(
            "UPDATE threads SET metadata=jsonb_set(metadata,'{vm,stop_without_guest}',"
            "(SELECT jsonb_object_agg(key,CASE WHEN key IN "
            "('sent_at','gone_at','removed_at') AND value<>'null' "
            "THEN to_jsonb(value::text::float-$2::float) ELSE value END) "
            "FROM jsonb_each(metadata#>'{vm,stop_without_guest}'))) "
            "WHERE id=$1 AND metadata#>'{vm,stop_without_guest}' IS NOT NULL",
            UUID(self.owner),
            float(SETTLE_S),
        )

    async def deletes(self, tries=6, **options):
        """The Delete, again and again. What it answered before it was done."""
        answers = []
        for _ in range(tries):
            try:
                assert await self.flow(**options) == DELETED
            except HTTPException as exc:
                answers.append((exc.status_code, exc.detail["code"]))
                await self.time_passes()
                continue
            assert await self.db.get_thread(self.owner) is None
            assert self.disk_uid is None and not self.vm_there
            assert all(done for _s, done, _c in await self.clean_ups(self.owner))
            return answers
        pytest.fail(f"The Delete never ends: {answers}")

    async def takes_the_upgrade_back(self):
        """What its agent asks for when its new VM was not reached in time."""
        await thread_config_update.agent_abort_thread_vm_upgrade(
            None,
            self.owner,
            dependencies=SimpleNamespace(
                require_internal=AsyncMock(),
                store=self.db,
                vm_provisioner=self.provisioner,
                recovery_store=VMWorkspaceRecoveryStore(self.db),
            ),
        )

    async def its_account_goes(self):
        """One pass of the deletion of the person's account over its Sessions."""
        owner = await self.db.fetchval(
            "SELECT user_id::text FROM threads WHERE id=$1", UUID(self.owner)
        )
        dependencies = SimpleNamespace(
            store=self.db,
            end_thread_flow=self.flow,
            log=logging.getLogger("tests.account_retirement"),
        )
        try:
            await account_retirement._delete_sessions({"user_id": owner}, dependencies)
        except account_retirement.StepPending:
            return False
        assert await self.db.get_thread(self.owner) is None
        return True

    async def goes_with_its_account(self, tries=6):
        for _ in range(tries):
            if await self.its_account_goes():
                assert not self.vm_there
                assert all(done for _s, done, _c in await self.clean_ups(self.owner))
                return
            await self.time_passes()
        pytest.fail("The account never goes")

    def said(self, caplog):
        """The lines for an operator that name this disk."""
        return [
            record.getMessage()
            for record in caplog.records
            if record.levelno >= logging.WARNING
            and record.name == session_vm_disk_delete.__name__
            and self.claim in record.getMessage()
        ]


@pytest.fixture(autouse=True)
def nothing_said(monkeypatch):
    monkeypatch.setattr(session_vm_disk_delete, "_said", {}, raising=False)


async def _default(db, monkeypatch):
    """A Session with a VM that was used."""
    session, _before = await _home(db, monkeypatch)
    session.__class__, session.cluster.__class__ = Default, KubeVirt
    session.monkeypatch = monkeypatch
    monkeypatch.setattr(controller_module, "VM_PERSISTENT_ROOTDISK", False)
    monkeypatch.setenv("VM_PERSISTENT_ROOTDISK", "false")
    session.the_disk_vanishes()
    await session.writes(await session.record() | {"rootdisk": None})
    await session.gets_a_vm()
    await session.its_vm_boots()
    return session


async def _second_vm(db, monkeypatch, before="ended", files=False, told=True):
    """Its second VM is there and does not boot.

    ``before``: how the first one went. ``files``: somebody put a claim with files
    under the name of the disk in between, and the second VM was given it. ``told``
    False: its record does not know who made its disk, as an older controller does not
    say it."""
    session = await _default(db, monkeypatch)
    first = session.disk_uid
    # Its machine takes a moment to stop, and both ask again.
    end = {
        "ended": partial(session.flow, permanent=False),
        "upgrade_taken_back": session.takes_the_upgrade_back,
    }[before]
    with pytest.raises(HTTPException) as answer:
        await end()
    assert answer.value.status_code == 503
    session.cluster.machines_stop()
    await end()
    assert session.disk_uid is None and not session.vm_there
    if files:
        session.files_are_put_back()
    with monkeypatch.context() as once:
        if not told:
            once.setattr(
                session.controller, "_rootdisk_made_by", AsyncMock(return_value={})
            )
        await session.gets_a_vm()
    assert session.disk_uid != first
    session.the_guest(answers=False)
    return session


async def _no_vm(db, monkeypatch, state):
    """No VM of it is there, and somebody's files have the name of its disk.

    ``ended``: a person ended it. ``failed``: its next start failed, and nobody has
    looked since. ``at_rest``: the sweep has."""
    session = await _default(db, monkeypatch)
    with pytest.raises(HTTPException):
        await session.flow(permanent=False)
    session.cluster.machines_stop()
    await session.flow(permanent=False)
    if state != "ended":
        session.breaks("vm")
        assert await db.resume_thread(session.owner)
        assert not await session.start()
    session.files_are_put_back()
    if state == "at_rest":
        assert await session.prove(session.owner) == "proven"
    return session


BEFORE = pytest.mark.parametrize("before", ["ended", "upgrade_taken_back"])
NO_VM = pytest.mark.parametrize("state", ["ended", "failed", "at_rest"])
ACCOUNT = {"leave_another_claim": True}


# --- its own second VM -------------------------------------------------------


@pytest.mark.asyncio
@BEFORE
@pytest.mark.parametrize("by_hand", ["no", "at_once", "after_a_try"])
async def test_a_second_vm_that_did_not_boot_goes_with_its_session(
    db, monkeypatch, before, by_hand
):
    """``by_hand``: when an administrator deletes the VM."""
    session = await _second_vm(db, monkeypatch, before)
    if by_hand == "at_once":
        session.cluster.operator_deletes_vm(session.owner)
    elif by_hand == "after_a_try":
        with pytest.raises(HTTPException) as answer:
            await session.flow()
        assert answer.value.detail["code"] == STILL_GOING[1]
        if session.vm_there:
            session.cluster.operator_deletes_vm(session.owner)

    assert set(await session.deletes()) == {STILL_GOING}


@pytest.mark.asyncio
@BEFORE
@pytest.mark.parametrize("by_hand", [False, True])
async def test_it_goes_with_the_account_of_the_person(
    db, monkeypatch, caplog, before, by_hand
):
    session = await _second_vm(db, monkeypatch, before)
    if by_hand:
        session.cluster.operator_deletes_vm(session.owner)

    await session.goes_with_its_account()

    assert session.disk_uid is None
    assert session.said(caplog) == []


@pytest.mark.asyncio
async def test_an_older_controller_is_asked_again(db, monkeypatch, caplog):
    """It does not say who made the disk of a VM. Nothing begins until one does. The
    same without the DataVolume of that disk, so it says what to look at."""
    session = await _second_vm(db, monkeypatch, told=False)
    with monkeypatch.context() as once:
        once.setattr(
            session.controller, "_rootdisk_made_by", AsyncMock(return_value={})
        )
        for _ in range(2):
            assert session.claim in await session.refused(503, "vm_check_failed")
    (line,) = session.said(caplog)
    assert f"agent-vm-{session.owner} " in line

    await session.deletes()


# --- somebody's files under its next VM --------------------------------------


async def _on_the_files(db, monkeypatch, guest):
    """``silent``: it does not boot. ``answers``: it does, and nobody has seen it."""
    session = await _second_vm(db, monkeypatch, files=True)
    if guest == "answers":
        await session.its_vm_boots(seen=False)
    return session


GUEST = pytest.mark.parametrize("guest", ["silent", "answers"])


@pytest.mark.asyncio
@GUEST
async def test_files_that_would_go_with_the_vm_stop_the_delete(db, monkeypatch, guest):
    session = await _on_the_files(db, monkeypatch, guest)

    for _ in range(2):
        assert await session.refused(*NEEDS_HELP) == VM_TAKES_DISK_ALONG_MESSAGE

    # The operator has the files, and deletes the VM.
    session.cluster.operator_deletes_vm(session.owner)
    await session.deletes()


@pytest.mark.asyncio
@GUEST
async def test_an_account_waits_for_the_operator_and_says_so_once_a_day(
    db, monkeypatch, caplog, guest
):
    session = await _on_the_files(db, monkeypatch, guest)
    clock = SimpleNamespace(now=1000.0)
    monkeypatch.setattr(
        session_vm_disk_delete, "time", SimpleNamespace(monotonic=lambda: clock.now)
    )
    caplog.clear()

    for _ in range(2):
        # The End that comes first, and the Delete.
        await session.refused(
            *NEEDS_HELP, permanent=False, ahead_of_permanent_delete=True
        )
        await session.refused(*NEEDS_HELP, **ACCOUNT)
        assert not await session.its_account_goes()
    (line,) = session.said(caplog)
    assert f"agent-vm-{session.owner} " in line and session.disk_uid in line
    clock.now += 24 * 3600
    assert not await session.its_account_goes()
    assert len(session.said(caplog)) == 2

    session.cluster.operator_deletes_vm(session.owner)
    await session.goes_with_its_account()


@pytest.mark.asyncio
async def test_the_files_are_its_own_once_its_vm_has_run_on_them(db, monkeypatch):
    session = await _on_the_files(db, monkeypatch, "silent")
    await session.its_vm_boots()

    await session.deletes()


async def _ended_with_files(db, monkeypatch):
    """Somebody's files have the name of its disk, and its guest will not answer."""
    session = await _no_vm(db, monkeypatch, "ended")
    session.the_guest(answers=False)
    return session


@pytest.mark.asyncio
async def test_a_delete_while_its_vm_is_made_on_them_is_refused(db, monkeypatch):
    """The Delete was refused, so the person has pressed Resume, and Delete again."""
    session = await _ended_with_files(db, monkeypatch)
    files = session.disk_uid
    is_read = await session.its_vm_is_being_made(monkeypatch, session.gets_a_vm)
    session.after_the_first_question(monkeypatch, is_read)

    with pytest.raises(HTTPException) as answer:
        await session.flow()

    assert answer.value.detail["code"] == NEEDS_HELP[1]
    await session.has_not_begun()
    assert session.vm_there and session.disk_uid == files


@pytest.mark.asyncio
@pytest.mark.parametrize("account", [False, True])
@AFTER_THE_LAST_QUESTION
async def test_a_vm_that_comes_after_the_last_question_stops_the_delete(
    db, monkeypatch, resumed, code, account
):
    """Nothing was there when it was asked. Begin has seen a VM on somebody's files."""
    session = await _ended_with_files(db, monkeypatch)
    session.the_disk_vanishes()
    if resumed == "before":
        assert await db.resume_thread(session.owner)

    async def a_vm_on_files():
        session.files_are_put_back()
        await session.gets_a_vm()

    session.before_begin(monkeypatch, a_vm_on_files)
    options = ACCOUNT if account else {}
    with pytest.raises(HTTPException) as answer:
        await session.flow(**options)

    assert (answer.value.status_code, answer.value.detail["code"]) == code
    await session.has_not_begun()
    await session.refused(*NEEDS_HELP, **options)

    session.cluster.operator_deletes_vm(session.owner)
    await session.deletes(**options)


@pytest.mark.asyncio
async def test_a_disk_that_comes_on_record_after_the_last_question_is_asked_about(
    db, monkeypatch
):
    """KubeVirt makes the claim a moment after the answer about the VM."""
    session = await _on_the_files(db, monkeypatch, "silent")
    vm = await session.record()
    await session.writes(vm | {"rootdisk_pvc_uid": None})
    session.before_begin(monkeypatch, partial(session.writes, vm))

    with pytest.raises(HTTPException) as answer:
        await session.flow()

    assert answer.value.detail["code"] == "vm_check_failed"
    await session.has_not_begun()
    await session.refused(*NEEDS_HELP)


# --- somebody's files without a VM -------------------------------------------


@pytest.mark.asyncio
@NO_VM
async def test_files_without_a_vm_stop_the_delete_until_they_are_gone(
    db, monkeypatch, state
):
    session = await _no_vm(db, monkeypatch, state)
    await session.names_the_claim()

    session.the_disk_vanishes()

    await session.deletes()


@pytest.mark.asyncio
@pytest.mark.parametrize("account", [False, True])
async def test_a_claim_that_still_names_its_datavolume_is_waited_for(
    db, monkeypatch, account
):
    """Somebody left that in the backup. Kubernetes deletes such a claim a moment after
    it was applied, and SRW does not touch it."""
    session = await _no_vm(db, monkeypatch, "ended")
    files = session.disk_uid
    session.cluster.objects["pvc", session.claim]["metadata"]["ownerReferences"] = [
        {"kind": "DataVolume", "name": session.claim, "uid": str(uuid4())}
    ]

    for _ in range(2):
        await session.refused(503, "vm_check_failed", **(ACCOUNT if account else {}))
        if account:
            assert not await session.its_account_goes()
        assert session.disk_uid == files
    session.the_disk_vanishes()

    await (session.goes_with_its_account() if account else session.deletes())


@pytest.mark.asyncio
@NO_VM
async def test_an_account_goes_without_them(db, monkeypatch, caplog, state):
    session = await _no_vm(db, monkeypatch, state)
    files = session.disk_uid
    caplog.clear()

    await session.goes_with_its_account()

    assert session.disk_uid == files
    (line,) = session.said(caplog)
    assert files in line


@pytest.mark.asyncio
@pytest.mark.parametrize("state", ["failed", "at_rest"])
async def test_an_end_goes_on_and_leaves_them(db, monkeypatch, state):
    session = await _no_vm(db, monkeypatch, state)
    files = session.disk_uid

    assert (await session.flow(permanent=False))["status"] == "ended"

    assert session.disk_uid == files
    await session.names_the_claim()


def _the_controller_adds(session, monkeypatch, says):
    asks = session.provisioner.what_is_left_of_job_vm

    async def answer(*args):
        return {**await asks(*args), **says}

    monkeypatch.setattr(session.provisioner, "what_is_left_of_job_vm", answer)


@pytest.mark.asyncio
@pytest.mark.parametrize("says", [{"maker_known": False}, {"going": True}])
async def test_nobody_is_sent_to_a_disk_while_it_helps_to_wait(db, monkeypatch, says):
    """Nobody can read now who made it, or it is being deleted already."""
    session = await _no_vm(db, monkeypatch, "ended")
    with monkeypatch.context() as once:
        _the_controller_adds(session, once, says)
        for account in ({}, ACCOUNT):
            await session.refused(503, "vm_check_failed", **account)

    await session.names_the_claim()


@pytest.mark.asyncio
async def test_a_vm_whose_disk_is_being_deleted_goes(db, monkeypatch):
    """Nobody can save those files any more, and the VM has to stop."""
    session = await _on_the_files(db, monkeypatch, "silent")
    _the_controller_adds(session, monkeypatch, {"going": True})

    await session.deletes()


@pytest.mark.asyncio
@pytest.mark.parametrize("state", ["ended", "failed", "second_vm", "on_the_files"])
async def test_a_silent_controller_changes_nothing(db, monkeypatch, caplog, state):
    """The clean-ups ask every few seconds, so it is logged once a day."""
    if state == "second_vm":
        session = await _second_vm(db, monkeypatch, told=False)
    elif state == "on_the_files":
        session = await _on_the_files(db, monkeypatch, "silent")
    else:
        session = await _no_vm(db, monkeypatch, state)

    def silent(request):
        raise httpx.ConnectError("no controller", request=request)

    client = session.provisioner._http_client
    monkeypatch.setattr(client, "_transport", httpx.MockTransport(silent))

    for _ in range(3):
        message = await session.refused(503, "vm_check_failed")
        assert "again in a few minutes" in message
    assert caplog.text.count("is not deleted: the VM controller does not say") == 1


@pytest.mark.asyncio
async def test_where_vms_are_switched_off_it_says_so(db, monkeypatch):
    """Waiting does not help there."""
    session = await _no_vm(db, monkeypatch, "ended")
    monkeypatch.setenv("VM_MODE", "off")

    message = await session.refused(503, "vm_check_failed")

    assert "VMs are switched off" in message and "minutes" not in message
