"""A Job whose VM does not answer goes on with a new VM on the same disk.

On real PostgreSQL, with the real completion route, the dispatcher's real
decision and clean-up, the real recovery store and provisioner. Only the VM
controller, the guest and the clock are faked.
"""
# ruff: noqa: F811 -- imported pytest fixtures and their parameter names

from __future__ import annotations

import asyncio
import json
import logging
import time
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from fastapi import HTTPException

from orchestrator.services import (
    dispatch_guards,
    legacy_job_completion,
    vm_provisioning_cleanup,
)
from orchestrator.services import managed_repository_process_retirement as retirement
from orchestrator.services import vm_provisioner as vm_provisioner_module
from orchestrator.services.vm_creation_preflight import VMCreationPreflightStore
from orchestrator.services.vm_provisioner import STOP_WITHOUT_GUEST_SETTLE_S
from orchestrator.services.vm_workspace_recovery_store import (
    VMWorkspaceRecoveryStore,
    acquire_vm_cleanup_permit,
)
from shared.operator_pause_hold import OPERATOR_PAUSE_HOLD_CONTEXT_KEY
from tests.test_job_end_saves_first_real_postgres import (
    Killed,
    _admissions,
    _open_admissions,
    _unchecked,
)
from tests.test_job_vm_final_save_real_postgres import _context, _delete_by_person
from tests.test_vm_lifecycle_cleanup_real_postgres import (
    ControllerFake,
    _marker,
    _pinned_claim,
    _receipt,
    _set_vm,
    _vm,
    _warnings,
    _schema_applied,  # noqa: F401
    controller_settings,  # noqa: F401
    db,  # noqa: F401
    pg_dsn,  # noqa: F401
    postgres_db_fixture,  # noqa: F401
    profiled_idle_image_policy,  # noqa: F401
)
from tests.test_vm_not_replaced_real_postgres import (
    LANES,
    _no_pause,  # noqa: F401
    _offered,
    _report,
    _resume,
    _running_job,
)

RECYCLE = "dispatcher_vm_recycle"
OLD_RECOVERY = "legacy_vm_recovery_release"
REPLACED = "SRW is replacing it; the files stay on its disk."
KEEP = {"purge_disk": False}
TICK_S = 15


class Clock:
    """The orchestrator's wall clock. Only the modules that wait read it."""

    def __init__(self, monkeypatch):
        self.now = time.time()
        fake = SimpleNamespace(**vars(time))
        fake.time = lambda: self.now
        for module in (vm_provisioner_module, legacy_job_completion):
            monkeypatch.setattr(module, "time", fake, raising=False)


class Guest:
    """What the stop program of a VM answers over SSH.

    ``stops``: its processes are gone. ``refuses``: it answers, and not with
    that. ``silent``: no connection, or no answer.
    """

    def __init__(self, monkeypatch):
        self.says = "stops"
        self.asked = 0
        monkeypatch.setattr(
            vm_provisioner_module, "retire_managed_repository_processes", self
        )

    async def __call__(self, *, silence_raises=False, **_endpoint):
        self.asked += 1
        if self.says == "silent" and silence_raises:
            raise retirement.WorkspaceSilent
        return self.says == "stops"


class Dispatcher:
    """What the dispatcher does with the VM of one Job, tick by tick."""

    def __init__(self, db, clock, owner, controller):
        self.db, self.clock = db, clock
        self.owner, self.controller = owner, controller
        self.began = clock.now

    async def decision(self):
        vm = await _vm(self.db, self.owner)
        return dispatch_guards.vm_provisioning_decision(
            vm,
            provision_attempts=vm.get("provision_attempts") or 0,
            max_provision_attempts=3,
            now=self.clock.now,
            timeout_s=600,
        )

    async def tick(self):
        if str(self.owner) not in await _offered(self.db):
            return None
        decision = await self.decision()
        await vm_provisioning_cleanup.handle_provisioning_wait(
            decision,
            str(self.owner),
            await _vm(self.db, self.owner),
            db=self.db,
            provisioner=self.controller,
            recovery_store=VMWorkspaceRecoveryStore(self.db),
            now=self.clock.now,
        )
        return decision

    @property
    def passed(self):
        return self.clock.now - self.began


async def _ticks_until(done, *dispatchers, limit_s=4 * 3600):
    """Let time pass for all of them, and say how long it took."""
    clock = dispatchers[0].clock
    began = clock.now
    while not await done():
        assert clock.now - began <= limit_s, "nothing happened in that time"
        clock.now += TICK_S
        for dispatcher in dispatchers:
            await dispatcher.tick()
    return clock.now - began


async def _for(seconds, *dispatchers):
    end = dispatchers[0].clock.now + seconds

    async def over():
        return dispatchers[0].clock.now >= end

    await _ticks_until(over, *dispatchers)


def _stopped(controller):
    async def stopped():
        return bool(controller.deletes)

    return stopped


def _freed(db, owner):
    async def freed():
        return (await _vm(db, owner)).get("status") == "deleted"

    return freed


async def _silent_job(db, monkeypatch, lane="pinned", *, says="silent"):
    """A Job whose agent has just reported that its VM does not answer."""
    owner, controller = await _running_job(db, monkeypatch, lane)
    clock, guest = Clock(monkeypatch), Guest(monkeypatch)
    guest.says = says
    await _report(db, owner, lane)
    return owner, controller, guest, Dispatcher(db, clock, owner, controller)


async def _another_silent_job(db, monkeypatch, clock):
    """A second Job with a VM of its own, in the same trouble."""
    await db.execute("UPDATE agents SET hostname='agent-' || id::text")
    owner, *_rest, identity = await _pinned_claim(db)
    controller = ControllerFake(identity)
    controller.connect(db)
    monkeypatch.setattr(vm_provisioner_module, "vm_provisioner", controller)
    await _report(db, owner, "pinned")
    return owner, controller, Dispatcher(db, clock, owner, controller)


async def _new_vm(db, owner, controller):
    """The next start: another VM on the disk with the same name."""
    fresh = controller._fresh_provision_ctx()
    controller.identity = {
        "generation": fresh["provision_generation"],
        "vm_uid": str(uuid4()),
        "pvc_uid": controller.identity["pvc_uid"],
    }
    controller.vm_present = True
    controller.vmi_uid = str(uuid4())
    await _set_vm(
        db,
        owner,
        **fresh
        | {
            "status": "ready",
            "identity_authenticated": True,
            "identity_provision_generation": fresh["provision_generation"],
            "vm_uid": controller.identity["vm_uid"],
            "rootdisk_pvc_uid": controller.identity["pvc_uid"],
            "ssh_host": "10.42.0.92",
            "ssh_port": 22,
            "ssh_host_key_fingerprint": "SHA256:" + "B" * 43,
            "ssh_verified_at": datetime.now(timezone.utc).isoformat(),
        },
    )


async def _is_replaced(db, owner, controller, *, open_as=RECYCLE):
    """The VM is gone, its stop is proven, its disk is there for the next one."""
    vm = await _vm(db, owner)
    assert (vm["status"], vm["rootdisk"]) == ("deleted", "kept")
    assert controller.deletes == [KEEP] and controller.disk_present
    assert await _admissions(db, owner) == [(open_as, "completed")]
    assert await _receipt(db, owner, controller.identity)
    assert str(owner) in await _offered(db)
    # What a create with VM_CREATION_RETRY_ENABLED asks: whose disk, and is it free.
    job = await db.get_job(str(owner)) | {"context": {"last_vm": vm}}
    async with db.acquire() as conn, conn.transaction():
        next_vm = await VMCreationPreflightStore(db)._own_predecessor(conn, job, vm)
    assert next_vm["expected_pvc_uid"] == controller.identity["pvc_uid"]


async def _page(db, owner):
    return (await db.get_job(str(owner)))["error_message"]


# --- a VM that is silent ----------------------------------------------------


@pytest.mark.asyncio
@LANES
async def test_a_silent_vm_is_stopped_from_outside_and_the_job_goes_on(
    db, monkeypatch, lane
):
    owner, controller, guest, dispatcher = await _silent_job(db, monkeypatch, lane)
    disk = controller.identity["pvc_uid"]

    # One silent try stops nothing. The Job waits, and its page says why.
    assert controller.deletes == [] and controller.vm_present
    assert await _open_admissions(db, owner) == [(RECYCLE, None)]
    assert (await db.get_job(str(owner)))["status"] == "paused"
    assert REPLACED in await _page(db, owner)
    assert await dispatcher.decision() == dispatch_guards.VM_WAIT

    silent_for = await _ticks_until(_stopped(controller), dispatcher)

    assert 180 <= silent_for <= 180 + 2 * TICK_S
    assert guest.asked == 3
    assert controller.deletes == [KEEP]
    # Accepted is not gone: no new VM before the stop is proven.
    assert not await _receipt(db, owner, controller.identity)
    assert REPLACED in await _page(db, owner)

    settled_for = await _ticks_until(_freed(db, owner), dispatcher)

    assert STOP_WITHOUT_GUEST_SETTLE_S <= settled_for
    assert settled_for <= STOP_WITHOUT_GUEST_SETTLE_S + 180
    assert guest.asked == 3
    await _is_replaced(db, owner, controller)
    assert await dispatcher.decision() == dispatch_guards.VM_PROVISION
    assert REPLACED in await _page(db, owner)

    await _new_vm(db, owner, controller)
    vm = await _vm(db, owner)
    assert vm["rootdisk_pvc_uid"] == disk
    # Nothing of the old silence is left for the next VM.
    assert not vm.get("guest_silence") and not vm["retirement_cleanup_pending"]
    assert await dispatcher.decision() == dispatch_guards.VM_READY
    if lane != "stateless":
        agent = await db.fetchval("SELECT id FROM agents")
        assert await db.claim_job_for_agent(str(owner), str(agent))
        job = await db.get_job(str(owner))
        assert (job["status"], job["error_message"]) == ("processing", None)


@pytest.mark.asyncio
@LANES
async def test_a_vm_that_comes_back_is_stopped_by_its_guest(db, monkeypatch, lane):
    owner, controller, guest, dispatcher = await _silent_job(db, monkeypatch, lane)
    await _for(90, dispatcher)
    assert guest.asked == 2 and controller.deletes == []

    guest.says = "stops"
    await _ticks_until(_freed(db, owner), dispatcher)

    # Its processes are proven gone. Nobody had to wait for a node.
    assert await _marker(db, owner) is None
    await _is_replaced(db, owner, controller)
    assert dispatcher.passed <= 180 + 2 * TICK_S


@pytest.mark.asyncio
async def test_a_vm_that_answers_no_is_never_stopped_from_outside(
    db, monkeypatch, caplog
):
    with caplog.at_level(logging.WARNING):
        owner, controller, guest, dispatcher = await _silent_job(
            db, monkeypatch, says="refuses"
        )
        await _for(3600, dispatcher)

    assert guest.asked > 5
    assert controller.deletes == [] and controller.vm_present
    assert len(_warnings(caplog, "VM cleanup")) == 1
    assert await _open_admissions(db, owner) == [(RECYCLE, None)]


@pytest.mark.asyncio
async def test_an_answer_in_between_starts_the_time_again(db, monkeypatch):
    owner, controller, guest, dispatcher = await _silent_job(db, monkeypatch)
    await _for(30, dispatcher)
    guest.says = "refuses"

    async def asked_again():
        return guest.asked == 2

    await _ticks_until(asked_again, dispatcher)
    guest.says = "silent"

    async def asked_a_third_time():
        return guest.asked == 3

    await _ticks_until(asked_a_third_time, dispatcher)
    assert dispatcher.passed >= 180
    assert controller.deletes == []
    silent_since = dispatcher.clock.now

    await _ticks_until(_stopped(controller), dispatcher)

    assert dispatcher.clock.now - silent_since >= 180
    assert guest.asked >= 5


@pytest.mark.asyncio
@pytest.mark.parametrize("old", ["vm", "admission"])
async def test_an_older_silence_does_not_count(db, monkeypatch, old):
    owner, controller, guest, dispatcher = await _silent_job(db, monkeypatch)
    silence = (await _vm(db, owner))["guest_silence"]
    silence |= {"since": dispatcher.clock.now - 9999, "tries": 9}
    silence["vm_uid" if old == "vm" else "admission_id"] = str(uuid4())
    await _set_vm(db, owner, guest_silence=silence)

    await _for(150, dispatcher)

    assert guest.asked == 2 and controller.deletes == []
    assert (await _vm(db, owner))["guest_silence"]["tries"] == 1


@pytest.mark.asyncio
async def test_the_time_survives_a_restart(db, monkeypatch):
    owner, controller, guest, dispatcher = await _silent_job(db, monkeypatch)
    await _for(90, dispatcher)
    again = ControllerFake(controller.identity)
    again.connect(db)

    await _ticks_until(_stopped(again), Dispatcher(db, dispatcher.clock, owner, again))

    assert guest.asked == 3
    assert 180 <= dispatcher.passed <= 180 + 2 * TICK_S


@pytest.mark.asyncio
async def test_a_try_that_asked_nobody_does_not_count(db, monkeypatch):
    """The controller restarts. Nobody asks the guest then."""
    owner, controller, guest, dispatcher = await _silent_job(db, monkeypatch)
    ask = controller._query_http
    controller._query_http = AsyncMock(return_value=None)
    await _for(600, dispatcher)
    assert guest.asked == 1 and controller.deletes == []
    controller._query_http = ask

    await _ticks_until(_stopped(controller), dispatcher)

    assert guest.asked == 3


@pytest.mark.asyncio
async def test_a_vm_without_a_known_key_was_not_asked(db, monkeypatch):
    """That is our fault, not its silence: it may be healthy."""
    owner, controller = await _running_job(db, monkeypatch, "pinned")
    await _set_vm(db, owner, ssh_host_key_fingerprint=None)
    clock, guest = Clock(monkeypatch), Guest(monkeypatch)
    guest.says = "silent"
    await _report(db, owner, "pinned")

    await _for(3600, Dispatcher(db, clock, owner, controller))

    assert guest.asked == 0
    assert controller.deletes == [] and controller.vm_present


@pytest.mark.asyncio
@LANES
async def test_a_resume_meanwhile_does_not_start_the_job_on_the_old_vm(
    db, monkeypatch, lane
):
    owner, controller, _guest, dispatcher = await _silent_job(db, monkeypatch, lane)

    await _resume(db, owner)

    assert await dispatcher.decision() == dispatch_guards.VM_WAIT
    assert controller.deletes == []
    if lane == "stateless":
        return
    agent = await db.fetchval("SELECT id FROM agents")
    assert not await db.claim_job_for_agent(str(owner), str(agent))
    assert 180 <= await _ticks_until(_stopped(controller), dispatcher)
    await _ticks_until(_freed(db, owner), dispatcher)
    await _is_replaced(db, owner, controller)


@pytest.mark.asyncio
async def test_a_second_report_of_the_same_loss_changes_nothing(db, monkeypatch):
    owner, controller, guest, _dispatcher = await _silent_job(db, monkeypatch)
    before = await _vm(db, owner)

    with pytest.raises(HTTPException):
        await _report(db, owner, "pinned")

    assert await _vm(db, owner) == before
    assert guest.asked == 1 and controller.deletes == []


# --- the orchestrator dies, or there are two ---------------------------------


@pytest.mark.asyncio
@pytest.mark.parametrize("lane", ["pinned", "pinned_command"])
@pytest.mark.parametrize("says", ["silent", "stops"])
@pytest.mark.parametrize(
    "crash",
    ["paused", "admitted", "asked", "marked", "sent", "proven", "closed"],
)
async def test_a_crash_at_each_step_changes_nothing(db, monkeypatch, lane, says, crash):
    owner, controller = await _running_job(db, monkeypatch, lane)
    clock, guest = Clock(monkeypatch), Guest(monkeypatch)
    guest.says = says
    dispatcher = Dispatcher(db, clock, owner, controller)
    left = [1]

    def dies_once(target, name, *, after=False, when=lambda *_a, **_k: True):
        real = getattr(target, name)

        async def step(*args, **kwargs):
            dies = left[0] and when(*args, **kwargs)
            if dies and not after:
                left[0] = 0
                raise Killed
            result = await real(*args, **kwargs)
            if dies:
                left[0] = 0
                raise Killed
            return result

        monkeypatch.setattr(target, name, step)

    merge = "merge_vm_context_if_provision_generation"
    if crash == "paused":
        dies_once(vm_provisioning_cleanup, "acquire_vm_cleanup_permit")
    elif crash == "admitted":
        dies_once(controller, "release_vm_captured")
    elif crash == "asked":
        dies_once(controller, "release_vm_captured", after=True)
    elif crash == "marked":
        dies_once(controller, "_delete_http")
    elif crash == "sent":
        dies_once(controller, "_delete_http", after=True)
    elif crash == "proven":
        dies_once(vm_provisioning_cleanup, "complete_vm_cleanup_permit")
    else:
        dies_once(
            db,
            merge,
            when=lambda _id, _gen, updates, **_k: (
                updates.get("retirement_cleanup_pending") is False
            ),
        )

    try:
        await _report(db, owner, lane)
    except Killed:
        pass
    # The Job never runs on beside a VM that may still work on its command.
    assert (await db.get_job(str(owner)))["status"] == "paused"
    assert await dispatcher.decision() != dispatch_guards.VM_READY

    while clock.now - dispatcher.began < 3600:
        clock.now += TICK_S
        try:
            await dispatcher.tick()
        except Killed:
            continue
        if await _freed(db, owner)():
            break

    assert left == [0], "the step was never reached"
    await _is_replaced(db, owner, controller)
    assert await _open_admissions(db, owner) == []
    if says == "silent":
        assert dispatcher.passed >= 180 + STOP_WITHOUT_GUEST_SETTLE_S


@pytest.mark.asyncio
@pytest.mark.parametrize("says", ["silent", "stops"])
async def test_two_orchestrators_replace_it_once(db, monkeypatch, says):
    owner, controller, guest, first = await _silent_job(db, monkeypatch)
    second = Dispatcher(db, first.clock, owner, controller)
    guest.says = says

    while not await _freed(db, owner)():
        assert first.passed < 3600
        first.clock.now += TICK_S
        await asyncio.gather(first.tick(), second.tick())
        if says == "silent" and first.passed < 180:
            assert controller.deletes == []

    # The same VM, by its UID. Whoever is second deletes nothing new.
    assert all(delete == KEEP for delete in controller.deletes)
    assert controller.disk_present
    assert await _admissions(db, owner) == [(RECYCLE, "completed")]
    vm = await _vm(db, owner)
    assert (vm["status"], vm["rootdisk"]) == ("deleted", "kept")
    if says == "silent":
        assert first.passed >= 180 + STOP_WITHOUT_GUEST_SETTLE_S


# --- a person ends the Job meanwhile -----------------------------------------


@pytest.mark.asyncio
@pytest.mark.parametrize("step", ["silent", "stopped", "freed"])
async def test_a_cancel_at_each_step_keeps_the_disk_and_starts_nothing(
    db, monkeypatch, step
):
    owner, controller, guest, dispatcher = await _silent_job(db, monkeypatch)
    if step != "silent":
        await _ticks_until(_stopped(controller), dispatcher)
    if step == "freed":
        await _ticks_until(_freed(db, owner), dispatcher)
    deletes, asked = list(controller.deletes), guest.asked

    assert await db.cancel_job(str(owner))
    await _for(3600, dispatcher)

    # The dispatcher has nothing to do with it any more.
    assert await dispatcher.tick() is None
    assert (controller.deletes, guest.asked) == (deletes, asked)
    assert controller.disk_present
    assert (await db.get_job(str(owner)))["status"] == "cancelled"


@pytest.mark.asyncio
@pytest.mark.parametrize("step", ["silent", "stopped", "freed"])
async def test_a_delete_at_each_step_never_starts_a_new_vm(db, monkeypatch, step):
    owner, controller, guest, dispatcher = await _silent_job(db, monkeypatch)
    if step != "silent":
        await _ticks_until(_stopped(controller), dispatcher)
    if step == "freed":
        await _ticks_until(_freed(db, owner), dispatcher)
    monkeypatch.setattr(db, "delete_job", AsyncMock(return_value=True))

    try:
        await _delete_by_person(db, controller, owner)
    except Exception as refused:
        assert getattr(refused, "status_code", None) in {409, 503}, refused
    await _for(1800, dispatcher)

    vm = await _vm(db, owner)
    assert vm["provision_generation"] == controller.identity["generation"]
    assert len(controller.deletes) <= 2


# --- one VM is silent, or all of them are ------------------------------------


@pytest.mark.asyncio
async def test_an_outage_of_ten_minutes_stops_no_healthy_vm(db, monkeypatch):
    owner, controller, guest, first = await _silent_job(db, monkeypatch)
    other, controller_2, second = await _another_silent_job(
        db, monkeypatch, first.clock
    )
    await _for(600, first, second)
    assert controller.deletes == controller_2.deletes == []
    assert guest.asked >= 6

    guest.says = "stops"

    async def both():
        return await _freed(db, owner)() and await _freed(db, other)()

    await _ticks_until(both, first, second)

    for job, vm in ((owner, controller), (other, controller_2)):
        assert await _marker(db, job) is None
        await _is_replaced(db, job, vm)


@pytest.mark.asyncio
async def test_two_that_are_silent_wait_half_an_hour(db, monkeypatch):
    owner, controller, _guest, first = await _silent_job(db, monkeypatch)
    other, controller_2, second = await _another_silent_job(
        db, monkeypatch, first.clock
    )

    async def one():
        return controller.deletes or controller_2.deletes

    silent_for = await _ticks_until(one, first, second)

    assert 1800 <= silent_for <= 1800 + 300 + TICK_S

    async def both():
        return await _freed(db, owner)() and await _freed(db, other)()

    await _ticks_until(both, first, second)
    await _is_replaced(db, owner, controller)
    await _is_replaced(db, other, controller_2)


@pytest.mark.asyncio
@pytest.mark.parametrize("answer", ["stops", "refuses"])
async def test_the_answer_of_the_other_brings_back_three_minutes(
    db, monkeypatch, answer
):
    owner, controller, guest, first = await _silent_job(db, monkeypatch)
    other, controller_2, second = await _another_silent_job(
        db, monkeypatch, first.clock
    )
    await _for(300, first, second)
    assert controller.deletes == []

    guest.says = answer
    await _set_vm(db, other, retirement_retry_after=None)
    await second.tick()
    guest.says = "silent"
    assert (await _freed(db, other)()) is (answer == "stops")

    answered_after = await _ticks_until(_stopped(controller), first)

    assert answered_after <= 300 + TICK_S
    if answer == "refuses":
        assert controller_2.deletes == []


@pytest.mark.asyncio
@pytest.mark.parametrize("kind", ["job", "session"])
@pytest.mark.parametrize("ready", ["before", "since"])
async def test_a_vm_that_became_ready_since_is_an_answer_too(
    db, monkeypatch, kind, ready
):
    owner, controller, _guest, first = await _silent_job(db, monkeypatch)
    _other, _controller_2, second = await _another_silent_job(
        db, monkeypatch, first.clock
    )
    at = first.clock.now + (60 if ready == "since" else -60)
    vm = json.dumps(
        {"ssh_verified_at": datetime.fromtimestamp(at, timezone.utc).isoformat()}
    )
    if kind == "job":
        await db.execute(
            "INSERT INTO jobs(description,status,context) VALUES('healthy',"
            "'completed',jsonb_build_object('vm',$1::jsonb))",
            vm,
        )
    else:
        user = await db.fetchval(
            "INSERT INTO users(display_name,is_approved) VALUES('p',TRUE) RETURNING id"
        )
        await db.execute(
            "INSERT INTO threads(id,status,user_id,metadata) "
            "VALUES($1,'active',$2,jsonb_build_object('vm',$3::jsonb))",
            uuid4(),
            user,
            vm,
        )

    silent_for = await _ticks_until(_stopped(controller), first, second)

    assert (silent_for < 600) is (ready == "since")
    assert (silent_for >= 1800) is (ready == "before")


@pytest.mark.asyncio
@pytest.mark.parametrize("other_is", ["cancelled", "freed", "silent long ago"])
async def test_a_vm_that_is_no_longer_silent_does_not_count(db, monkeypatch, other_is):
    """Only what is silent in the same time speaks for an outage."""
    owner, controller, guest, first = await _silent_job(db, monkeypatch)
    other = first.owner
    if other_is == "cancelled":
        assert await db.cancel_job(str(other))
    elif other_is == "freed":
        await _ticks_until(_freed(db, other), first)
    else:
        await _ticks_until(_stopped(controller), first)
        first.clock.now += 30
    _owner, controller_2, second = await _another_silent_job(
        db, monkeypatch, first.clock
    )

    assert await _ticks_until(_stopped(controller_2), second) <= 180 + 2 * TICK_S


# --- a VM that somebody deleted, with and without its disk --------------------


@pytest.mark.asyncio
@LANES
async def test_a_vm_that_is_gone_is_replaced_when_its_stop_is_proven(
    db, monkeypatch, lane
):
    owner, controller = await _running_job(db, monkeypatch, lane)
    clock, guest = Clock(monkeypatch), Guest(monkeypatch)
    guest.says = "silent"
    # The orchestrator had seen where it runs.
    await controller.query_status(str(owner))
    controller.vm_present = False
    await _report(db, owner, lane)
    dispatcher = Dispatcher(db, clock, owner, controller)
    assert await _marker(db, owner) is not None

    took = await _ticks_until(_freed(db, owner), dispatcher)

    # There is nobody to ask, so nobody counts silent tries.
    assert guest.asked == 0
    assert STOP_WITHOUT_GUEST_SETTLE_S <= took <= STOP_WITHOUT_GUEST_SETTLE_S + 180
    assert (await _vm(db, owner))["rootdisk"] == "kept"
    assert await _admissions(db, owner) == [(RECYCLE, "completed")]


@pytest.mark.asyncio
@LANES
async def test_a_job_stops_when_its_vm_and_its_disk_are_gone(db, monkeypatch, lane):
    """Its files are lost. Only a person starts it again, on an empty disk."""
    owner, controller = await _running_job(db, monkeypatch, lane)
    clock, guest = Clock(monkeypatch), Guest(monkeypatch)
    guest.says = "silent"
    await controller.query_status(str(owner))
    controller.vm_present = controller.disk_present = False
    await _report(db, owner, lane)
    dispatcher = Dispatcher(db, clock, owner, controller)

    await _ticks_until(_freed(db, owner), dispatcher)

    assert await _open_admissions(db, owner) == []
    assert (await _vm(db, owner))["rootdisk"] is None
    job = await db.get_job(str(owner))
    assert job["status"] == "paused"
    context = await _context(db, owner)
    hold = context[OPERATOR_PAUSE_HOLD_CONTEXT_KEY]
    assert hold["source"] == "workspace_recovery_unavailable"
    page = job["error_message"]
    assert "disk" in page and "gone" in page and REPLACED not in page
    assert str(owner) not in await _offered(db)

    assert await _resume(db, owner)

    assert await dispatcher.decision() == dispatch_guards.VM_PROVISION
    if lane != "stateless":
        assert str(owner) in await _offered(db)


# --- a recovery that an older version left open -------------------------------


async def _left_open(db, monkeypatch, *, disk="stays"):
    """What a Job looks like whose VM was silent before the update."""
    owner, controller = await _running_job(db, monkeypatch, "pinned")
    clock, guest = Clock(monkeypatch), Guest(monkeypatch)
    guest.says = "silent"
    assert await db.pause_job(str(owner))
    identity = await controller.capture_vm_teardown_identity(str(owner))
    permit = await acquire_vm_cleanup_permit(
        VMWorkspaceRecoveryStore(db),
        owner_kind="job",
        owner_id=str(owner),
        identity=identity,
        source=OLD_RECOVERY,
        purge_disk=False,
    )
    assert permit.allowed
    outcome = await controller.release_vm_captured(
        str(owner), identity, purge_disk=False, capture_snapshot=False
    )
    assert outcome.disposition == "process_zero_unproven"
    vm = await _vm(db, owner)
    assert vm["status"] == "retiring_process_zero"
    # The dispatcher of that version was refused again and again.
    await _set_vm(
        db,
        owner,
        retirement_cleanup_pending=True,
        retirement_attempts=40,
        retirement_last_result="recovery_held",
    )
    if disk == "goes":
        controller.owns_disk = True
    elif disk == "unread":
        controller.hides = {"rootdisk_outlives_vm"}
    elif disk == "gone":
        controller.vm_present = controller.disk_present = False
    guest.asked = 0
    return owner, controller, guest, Dispatcher(db, clock, owner, controller)


@pytest.mark.asyncio
@pytest.mark.parametrize("says", ["silent", "stops"])
async def test_a_job_that_stood_still_before_the_update_comes_free(
    db, monkeypatch, says
):
    owner, controller, guest, dispatcher = await _left_open(db, monkeypatch)
    guest.says = says

    await dispatcher.tick()
    if says == "silent":
        # Its old silence does not count: nobody wrote down how long it was.
        assert controller.deletes == [] and guest.asked == 1
        assert REPLACED in await _page(db, owner)
        assert await _open_admissions(db, owner) == [(RECYCLE, None)]
        stopped_after = await _ticks_until(_stopped(controller), dispatcher)
        assert 180 <= stopped_after <= 180 + 2 * TICK_S
    await _ticks_until(_freed(db, owner), dispatcher)

    await _is_replaced(db, owner, controller)


@pytest.mark.asyncio
@pytest.mark.parametrize("says", ["silent", "stops"])
@pytest.mark.parametrize("disk", ["goes", "unread"])
async def test_a_job_that_stood_still_keeps_a_vm_that_takes_its_disk(
    db, monkeypatch, disk, says
):
    owner, controller, guest, dispatcher = await _left_open(db, monkeypatch, disk=disk)
    guest.says = says

    await _for(3600, dispatcher)

    assert controller.deletes == [] and controller.vm_present
    assert guest.asked == 0
    assert await _open_admissions(db, owner) == [(OLD_RECOVERY, None)]
    page = await _page(db, owner)
    if disk == "goes":
        assert "only on that VM" in page and "elet" in page and "Resume" not in page
        return
    # Nobody said that it goes. It is asked again.
    controller.hides = set()
    await _ticks_until(_freed(db, owner), dispatcher)
    await _is_replaced(db, owner, controller)


@pytest.mark.asyncio
async def test_a_job_that_stood_still_without_vm_and_disk_stops(db, monkeypatch):
    owner, controller, _guest, dispatcher = await _left_open(
        db, monkeypatch, disk="gone"
    )

    await _ticks_until(_freed(db, owner), dispatcher)

    assert await _open_admissions(db, owner) == []
    assert str(owner) not in await _offered(db)
    assert "gone" in await _page(db, owner)


@pytest.mark.asyncio
@pytest.mark.parametrize("change", ["cancelled", "another_vm", "child"])
async def test_an_old_recovery_is_taken_over_only_as_it_was(db, monkeypatch, change):
    owner, controller, _guest, _dispatcher = await _left_open(db, monkeypatch)
    identity = await controller.capture_vm_teardown_identity(str(owner))
    if change == "cancelled":
        assert await db.cancel_job(str(owner))
    elif change == "another_vm":
        await _unchecked(
            db,
            "UPDATE jobs SET context=jsonb_set(context,'{vm,provision_generation}',"
            "to_jsonb($2::text)) WHERE id=$1",
            owner,
            str(uuid4()),
        )
    else:
        await db.execute(
            "INSERT INTO vm_workspace_cleanup_admissions(id,owner_kind,owner_id,"
            "pvc_uid,source,request_id,intent_digest,parent_admission_id) "
            "SELECT gen_random_uuid(),owner_kind,owner_id,pvc_uid,'child',"
            "gen_random_uuid(),intent_digest,id "
            "FROM vm_workspace_cleanup_admissions WHERE owner_id=$1 AND source=$2",
            owner,
            OLD_RECOVERY,
        )
    before = await _vm(db, owner), await _page(db, owner)

    taken = await VMWorkspaceRecoveryStore(db).take_over_old_vm_recovery(
        str(owner), identity, vm_updates={"x": 1}, reason="no"
    )

    assert taken is False
    assert (await _vm(db, owner), await _page(db, owner)) == before
    assert (OLD_RECOVERY, None) in await _open_admissions(db, owner)
