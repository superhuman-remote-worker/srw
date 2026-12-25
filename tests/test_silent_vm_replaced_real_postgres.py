"""A Job whose VM does not answer goes on with a new VM on the same disk.

On real PostgreSQL, with the real completion route, the dispatcher's real
decision and clean-up, the real recovery store and provisioner. Only the VM
controller, the guest and the clock are faked.
"""
# ruff: noqa: F811 -- imported pytest fixtures and their parameter names

from __future__ import annotations

import asyncio
import dataclasses
import json
import logging
import time
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch
from uuid import uuid4

import pytest
from fastapi import HTTPException

from orchestrator.services import (
    dispatch_guards,
    job_dispatcher,
    legacy_job_completion,
    manifest_execution_snapshot,
    vm_provisioning_cleanup,
    vm_workspace_recovery_store,
)
from orchestrator.services import managed_repository_process_retirement as retirement
from orchestrator.services import vm_provisioner as vm_provisioner_module
from orchestrator.services.job_assignment import JobAssignmentOperations
from orchestrator.services.job_controls import JobControlOperations
from orchestrator.services.job_workspace_runtime import resume_missing_workspace
from orchestrator.services.vm_creation_preflight import VMCreationPreflightStore
from orchestrator.services.vm_creation_retry_store import (
    VMCreationRetryConflict,
    VMCreationRetryStore,
)
from orchestrator.services.vm_provisioner import (
    STOP_WITHOUT_GUEST_SETTLE_S,
    VMTeardownIdentity,
)
from orchestrator.services.vm_workspace_recovery_store import (
    CleanupPermit,
    VMWorkspaceRecoveryStore,
    acquire_vm_cleanup_permit,
)
from shared.operator_pause_hold import OPERATOR_PAUSE_HOLD_CONTEXT_KEY
from shared.worker_queue import claim_worker_batch
from tests import test_b11_job_dispatcher as dispatch_tests
from tests import test_vm_creation_effects_real_postgres as creation_effects
from tests import test_vm_creation_preflight_real_postgres as creation_preflight
from tests._vm_job_delete import the_row_may_go
from tests.test_job_control_operations import _operations
from tests.test_job_end_saves_first_real_postgres import (
    Killed,
    _admissions,
    _open_admissions,
    _unchecked,
)
from tests.test_job_vm_final_save_real_postgres import (
    _context,
    _delete_by_person,
    _start,
    _was_admitted_before,
)
from tests.test_vm_creation_configuration import controller as creation_controller
from tests.test_vm_lifecycle_cleanup_real_postgres import (
    ControllerFake,
    _marker,
    _pinned_claim,
    _receipt,
    _session,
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
from vm_controller import controller as vm_controller
from vm_controller.creation_configuration import resolve_creation_configuration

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
    that. ``silent``: no connection, or no answer. ``fault``: we could not ask.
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
        if self.says == "fault" and silence_raises:
            raise retirement.WorkspaceNotAsked("OSError ENETUNREACH")
        return self.says == "stops"


class Dispatcher:
    """What the dispatcher does with the VM of one Job, tick by tick.

    ``says``: what this guest answers, when it is not the same for all.
    """

    def __init__(self, db, clock, owner, controller, *, guest=None, says=None):
        self.db, self.clock = db, clock
        self.owner, self.controller = owner, controller
        self.guest, self.says = guest, says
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
        if self.says is not None:
            self.guest.says = self.says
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


class Reaper:
    """The pass that finishes what the dispatcher has left."""

    def __init__(self, db, clock, controller):
        self.clock = clock
        self.manager, *_rest = _start(db, controller)

    async def tick(self):
        await self.manager.settle_open_deletes()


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


async def _pause(db, owner):
    """A person's Pause of a Job that already waits."""
    return await db.hold_paused_job(str(owner), paused_by=str(uuid4()))


def _external(monkeypatch, controller):
    """The same controller, in another cluster: it is asked through NATS."""
    monkeypatch.setenv("VM_MODE", "external")
    monkeypatch.setattr(
        vm_provisioner_module,
        "nats_bridge",
        SimpleNamespace(
            is_available=True,
            lifecycle_identity_authenticated=True,
            query_vm_status=controller._query_http,
            request_vm_delete=controller._delete_http,
        ),
    )


def _person_deletes(db, monkeypatch, controller, owner):
    """A person who clicks Delete until it is done, with the reaper beside them."""
    the_row_may_go(db, monkeypatch)
    reaper, _reconciler, _store = _start(db, controller)

    async def deleted():
        try:
            answer = await _delete_by_person(db, controller, owner)
        except HTTPException as refused:
            assert refused.status_code in {409, 503}, refused
            await reaper.settle_open_deletes()
            return False
        return answer["status"] == "deleted"

    return deleted


def _dispatcher_deps(db, controller):
    """The real dispatcher in front of this controller, on both lanes."""
    controller.create_vm = AsyncMock(side_effect=AssertionError("a new VM"))
    return dataclasses.replace(
        dispatch_tests._deps(db, stateless_worker_enabled=True),
        vm_provisioner=controller,
        completion_control_boundary=SimpleNamespace(dispatch_guard_kwargs=dict),
        check_vm_permission=AsyncMock(),
    )


async def _dispatch(deps):
    # The rendered configuration of the Job is not what this is about.
    options = AsyncMock(return_value={})
    with patch.object(job_dispatcher, "vm_provisioning_options", options):
        await dispatch_tests.dispatch_pending_jobs(dependencies=deps)
        while tasks := list(deps.state.preflight_tasks):
            await asyncio.gather(*tasks)


async def _click_resume(db, tmp_path, owner):
    """The real Resume, on the Job's own row as the route loads it."""
    operations = _operations(tmp_path, store=db)
    operations = JobControlOperations(
        dataclasses.replace(
            operations.dependencies,
            get_vm_context=job_dispatcher._get_vm_context,
            resume_missing_workspace=lambda job: resume_missing_workspace(
                job, dependencies=SimpleNamespace(vm_mode=lambda: "same-cluster")
            ),
        )
    )
    with patch.object(
        manifest_execution_snapshot, "srw_snapshot_config", return_value=({}, {})
    ):
        return await operations.resume_job_internal(
            str(owner), user={"id": str(uuid4())}, job=await db.get_job(str(owner))
        )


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
async def test_the_page_promises_no_new_vm_where_nobody_can_stop_the_old_one(
    db, monkeypatch, lane
):
    """With ``VM_MODE=external`` only the guest can stop its VM."""
    owner, controller = await _running_job(db, monkeypatch, lane)
    _external(monkeypatch, controller)
    clock, guest = Clock(monkeypatch), Guest(monkeypatch)
    guest.says = "silent"
    await _report(db, owner, lane)
    dispatcher = Dispatcher(db, clock, owner, controller)

    await _for(3600, dispatcher)

    page = await _page(db, owner)
    assert "keeps asking it" in page and "an operator has to restart it" in page
    assert "replacing" not in page
    assert guest.asked > 5 and controller.deletes == []

    guest.says = "stops"
    await _ticks_until(_freed(db, owner), dispatcher)
    assert REPLACED in await _page(db, owner)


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
@pytest.mark.parametrize("missing", ["host key", "address", "route"])
async def test_a_vm_that_we_cannot_ask_is_neither_silent_nor_heard(
    db, monkeypatch, missing
):
    """That is our fault: it may be healthy, and it says nothing about others."""
    owner, controller = await _running_job(db, monkeypatch, "pinned")
    clock, guest = Clock(monkeypatch), Guest(monkeypatch)
    guest.says = "silent"
    if missing == "host key":
        await _set_vm(db, owner, ssh_host_key_fingerprint=None)
    elif missing == "address":
        await _set_vm(db, owner, ssh_host=None, ssh_port=None)
        controller.hides = {"pod_ip"}
    else:
        guest.says = "fault"
    await _report(db, owner, "pinned")

    await _for(3600, Dispatcher(db, clock, owner, controller))

    assert (guest.asked == 0) is (missing != "route")
    assert controller.deletes == [] and controller.vm_present
    vm = await _vm(db, owner)
    assert vm["retirement_last_result"] == "guest_not_asked"
    assert vm.get("guest_answered_at") is None
    assert not (vm["guest_silence"] or {}).get("tries")


@pytest.mark.asyncio
async def test_a_try_that_could_not_ask_does_not_start_the_time_again(db, monkeypatch):
    owner, controller, guest, dispatcher = await _silent_job(db, monkeypatch)
    guest.says = "fault"
    await _for(90, dispatcher)
    assert guest.asked == 2
    guest.says = "silent"

    silent_for = 90 + await _ticks_until(_stopped(controller), dispatcher)

    # At 0, 180 and 420 seconds. The one at 60 was none.
    assert guest.asked == 4
    assert 420 <= silent_for <= 420 + 4 * TICK_S


@pytest.mark.asyncio
async def test_a_refusal_that_another_pass_saw_is_not_overrun(db, monkeypatch):
    """It is written while this pass waits for its own answer."""
    owner, controller, guest, dispatcher = await _silent_job(db, monkeypatch)
    await _for(90, dispatcher)
    ask = guest.__call__

    async def another_pass_is_refused(**endpoint):
        silence = (await _vm(db, owner))["guest_silence"]
        await _set_vm(db, owner, guest_silence={"vm_uid": silence["vm_uid"]})
        return await ask(**endpoint)

    monkeypatch.setattr(
        vm_provisioner_module,
        "retire_managed_repository_processes",
        another_pass_is_refused,
    )

    async def asked_again():
        return guest.asked == 3

    await _ticks_until(asked_again, dispatcher)

    assert dispatcher.passed >= 180 and controller.deletes == []
    silence = (await _vm(db, owner))["guest_silence"]
    assert (silence["tries"], silence["since"]) == (1, dispatcher.clock.now)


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


ENDS = pytest.mark.parametrize("how", ["cancelled", "failed"])
BOTH = pytest.mark.parametrize("lane", ["pinned", "stateless"])


async def _ends(db, owner, how):
    """The Job ends while its VM is replaced, and nobody deletes it."""
    if how == "cancelled":
        assert await db.cancel_job(str(owner))
    else:
        assert await db.update_job_status(
            str(owner),
            status="failed",
            error_message="no such model",
            expected_status="paused",
        )


def _settled(db, owner):
    async def settled():
        return await _open_admissions(db, owner) == []

    return settled


async def _no_worker_has_it(db, owner):
    await _unchecked(
        db,
        "UPDATE run_queue SET state='done',leased_by=NULL,leased_until=NULL "
        "WHERE unit_id=$1",
        owner,
    )


@pytest.mark.asyncio
@ENDS
@BOTH
@pytest.mark.parametrize("retry", [False, True], ids=["", "retry"])
async def test_a_job_that_ended_without_its_vm_and_disk_can_go_on(
    db, monkeypatch, tmp_path, how, lane, retry
):
    monkeypatch.setenv("VM_CREATION_RETRY_ENABLED", str(retry).lower())
    owner, controller, dispatcher = await _lost(db, monkeypatch, lane)
    await _no_worker_has_it(db, owner)
    await _ends(db, owner, how)

    await _ticks_until(
        _settled(db, owner), dispatcher, Reaper(db, dispatcher.clock, controller)
    )

    assert await _admissions(db, owner) == [(RECYCLE, "completed")]
    old = await _vm(db, owner)
    assert (old["status"], old["rootdisk"]) == ("deleted", "gone")
    assert not old["retirement_cleanup_pending"]

    assert (await _click_resume(db, tmp_path, owner))["status"] == "queued"

    context = await _context(db, owner)
    assert "vm" not in context and context["last_vm"] == old
    if retry:
        _store, begun = await _begin_next_vm(db, owner)
        assert begun["expected_pvc_uid"] is None


@pytest.mark.asyncio
@BOTH
@pytest.mark.parametrize("how", ["cancelled", "failed", None])
@pytest.mark.parametrize("step", ["at once", "settled"])
async def test_a_job_that_lost_its_vm_and_disk_can_be_deleted(
    db, monkeypatch, how, lane, step
):
    owner, controller, dispatcher = await _lost(db, monkeypatch, lane)
    await _no_worker_has_it(db, owner)
    if how is not None:
        await _ends(db, owner, how)
    if step == "settled":
        await _ticks_until(
            _settled(db, owner), dispatcher, Reaper(db, dispatcher.clock, controller)
        )

    await _ticks_until(
        _person_deletes(db, monkeypatch, controller, owner), dispatcher, limit_s=1800
    )

    assert await _open_admissions(db, owner) == []


@pytest.mark.asyncio
@BOTH
@pytest.mark.parametrize("ended", [False, True], ids=["waits", "ended"])
async def test_a_disk_counts_as_gone_only_when_it_is(db, monkeypatch, lane, ended):
    """That it goes with its VM is noted before the delete is sent."""
    owner, controller, guest, dispatcher = await _silent_job(db, monkeypatch, lane)
    controller.owns_disk, guest.says = True, "stops"
    controller.disk_lingers = 10**6
    reaper = Reaper(db, dispatcher.clock, controller)
    if ended:
        await _ends(db, owner, "cancelled")

    await _for(1800, dispatcher, reaper)

    assert controller.deletes == [KEEP]
    assert (await _vm(db, owner)).get("rootdisk") != "gone"
    assert await _open_admissions(db, owner) == [(RECYCLE, None)]

    controller.disk_lingers = 0
    gone_after = await _ticks_until(_settled(db, owner), dispatcher, reaper)

    assert gone_after <= 60
    assert (await _vm(db, owner))["rootdisk"] == "gone"
    if not ended:
        await _waits_for_its_person(db, owner)


@pytest.mark.asyncio
@BOTH
async def test_the_reaper_leaves_a_waiting_job_without_its_disk_to_a_person(
    db, monkeypatch, lane
):
    """The next VM would start on an empty disk, and nobody would be told."""
    owner, controller, dispatcher = await _lost(db, monkeypatch, lane)
    await dispatcher.tick()
    # The reaper takes a recycle of a waiting Job only from an older version, which
    # ended the mark before the clean-up.
    await _unchecked(
        db,
        "UPDATE jobs SET context=jsonb_set(context,'{vm}',context->'vm' || "
        '\'{"status":"deleted","retirement_cleanup_pending":false}\') WHERE id=$1',
        owner,
    )

    await _for(4 * 3600, Reaper(db, dispatcher.clock, controller))

    assert await _open_admissions(db, owner) == [(RECYCLE, None)]
    assert (await _vm(db, owner)).get("rootdisk") != "gone"


@pytest.mark.asyncio
@ENDS
@BOTH
@pytest.mark.parametrize("step", ["silent", "stopped"])
async def test_a_resume_of_an_ended_job_waits_for_its_old_vm(
    db, monkeypatch, tmp_path, how, lane, step
):
    owner, controller, _guest, dispatcher = await _silent_job(db, monkeypatch, lane)
    await _no_worker_has_it(db, owner)
    if step == "stopped":
        await _ticks_until(_stopped(controller), dispatcher)
    await _ends(db, owner, how)
    before = await db.get_job(str(owner))

    with pytest.raises(HTTPException) as refused:
        await _click_resume(db, tmp_path, owner)

    assert refused.value.status_code == 409
    assert refused.value.detail == vm_provisioning_cleanup.VM_CLEANUP_IS_OPEN
    assert await db.get_job(str(owner)) == before
    # Also when the clean-up began after that look.
    assert not await db.shed_workspace_context(str(owner), "vm")
    assert not await db.queue_job_for_resume(str(owner), {}, expected_status=how)

    await _ticks_until(
        _settled(db, owner), dispatcher, Reaper(db, dispatcher.clock, controller)
    )
    assert (await _vm(db, owner))["rootdisk"] == "kept"
    assert (await _click_resume(db, tmp_path, owner))["status"] == "queued"


@pytest.mark.asyncio
@pytest.mark.parametrize("result", ["guest_not_asked", "disk_goes_with_vm"])
async def test_the_answer_for_an_ended_job_says_what_a_person_can_do(
    db, monkeypatch, tmp_path, result
):
    owner, *_rest = await _silent_job(db, monkeypatch)
    await _ends(db, owner, "failed")
    await _set_vm(db, owner, retirement_last_result=result)

    with pytest.raises(HTTPException) as refused:
        await _click_resume(db, tmp_path, owner)

    said = vm_provisioning_cleanup._TEXT_OF_RESULT[result]
    assert (refused.value.status_code, refused.value.detail) == (409, said)


async def _is_an_hour_old(db, owner):
    await _unchecked(
        db,
        "UPDATE vm_workspace_cleanup_admissions "
        "SET admitted_at=admitted_at-interval '61 minutes' WHERE owner_id=$1",
        owner,
    )


@pytest.mark.asyncio
@BOTH
@pytest.mark.parametrize("ended", [False, True], ids=["waits", "ended"])
async def test_a_disk_that_does_not_go_is_named_after_an_hour(
    db, monkeypatch, tmp_path, caplog, lane, ended
):
    owner, controller, guest, dispatcher = await _silent_job(db, monkeypatch, lane)
    await _no_worker_has_it(db, owner)
    controller.owns_disk, guest.says = True, "stops"
    controller.disk_lingers = 10**6
    reaper = Reaper(db, dispatcher.clock, controller)
    if ended:
        await _ends(db, owner, "failed")

    def named():
        return _warnings(caplog, "is still there")

    with caplog.at_level(logging.WARNING):
        await _for(3000, dispatcher, reaper)

        assert named() == []
        if not ended:
            assert REPLACED in await _page(db, owner)

        if ended:
            await _set_vm(db, owner, disk_stays={"since": 0, "reported": False})
        await _for(3 * 3600, dispatcher, reaper)

    [line] = named()
    assert f"agent-vm-{owner}-rootdisk" in line
    said = vm_provisioning_cleanup.VM_DISK_STAYS
    assert await _page(db, owner) == ("no such model" if ended else said)
    with pytest.raises(HTTPException) as refused:
        await _click_resume(db, tmp_path, owner)
    assert (refused.value.status_code, refused.value.detail) == (409, said)

    controller.disk_lingers = 0
    await _ticks_until(_settled(db, owner), dispatcher, reaper)

    vm = await _vm(db, owner)
    assert vm["rootdisk"] == "gone" and not vm["disk_stays"]
    if not ended:
        await _waits_for_its_person(db, owner)


async def _older_resume(db, owner):
    """PostgreSQL allows it only with the receipt that the VM's processes stopped."""
    await db.execute(
        "UPDATE jobs SET context=(context-'vm')||"
        "jsonb_build_object('last_vm',context->'vm') WHERE id=$1",
        owner,
    )


async def _put_aside(db, monkeypatch, lane, how):
    """Its recycle was not closed yet when an older version resumed the Job.

    That put the VM's record aside. The Job has ended again since."""
    owner, controller, guest, dispatcher = await _silent_job(db, monkeypatch, lane)
    await _no_worker_has_it(db, owner)
    guest.says = "stops"
    with monkeypatch.context() as dies:
        dies.setattr(
            vm_provisioning_cleanup,
            "complete_vm_cleanup_permit",
            AsyncMock(side_effect=Killed),
        )
        with pytest.raises(Killed):
            await _for(600, dispatcher)
    old = await _vm(db, owner)
    assert (old["status"], old["rootdisk"]) == ("deleted", "kept")
    await _ends(db, owner, how)
    await _older_resume(db, owner)
    assert await _open_admissions(db, owner) == [(RECYCLE, None)]
    return owner, controller, dispatcher.clock, old


@pytest.mark.asyncio
@ENDS
@BOTH
@pytest.mark.parametrize("now", ["no VM", "another VM"])
async def test_a_recycle_that_an_older_resume_left_open_is_closed(
    db, monkeypatch, tmp_path, caplog, how, lane, now
):
    owner, controller, clock, old = await _put_aside(db, monkeypatch, lane, how)
    if now == "another VM":
        record = old | controller._fresh_provision_ctx() | {"status": "deleted"}
        await _next_vm(db, owner, monkeypatch, controller, **record)

    with caplog.at_level(logging.WARNING):
        await Reaper(db, clock, controller).tick()

    assert await _admissions(db, owner) == [(RECYCLE, "completed")]
    assert not [r for r in caplog.records if r.levelno >= logging.ERROR]
    if now == "no VM":
        assert (await _click_resume(db, tmp_path, owner))["status"] == "queued"
        assert (await _context(db, owner))["last_vm"] == old


@pytest.mark.asyncio
@BOTH
async def test_such_a_recycle_without_a_proof_is_named_once(
    db, monkeypatch, tmp_path, caplog, lane
):
    owner, controller, clock, _old = await _put_aside(db, monkeypatch, lane, "failed")
    await _unchecked(
        db,
        "DELETE FROM managed_repository_process_zero_receipts WHERE owner_id=$1",
        owner,
    )
    reaper = Reaper(db, clock, controller)

    def named():
        return _warnings(caplog, "is not the one in the job's record")

    with caplog.at_level(logging.WARNING):
        await reaper.tick()
        assert named() == []
        await _is_an_hour_old(db, owner)
        for _ in range(3):
            await reaper.tick()

    [line] = named()
    assert str(owner) in line
    assert not [r for r in caplog.records if r.levelno >= logging.ERROR]
    assert await _open_admissions(db, owner) == [(RECYCLE, None)]
    with pytest.raises(HTTPException) as refused:
        await _click_resume(db, tmp_path, owner)
    assert refused.value.status_code == 409
    assert refused.value.detail == vm_provisioning_cleanup.VM_CLEANUP_IS_OPEN


async def _next_vm(db, owner, monkeypatch, controller, **record):
    """The Job has a record for its next VM. The controller answers about the VM that
    is there, also when it is asked for another; a signed answer is dropped then."""
    fresh = controller._fresh_provision_ctx() | record
    await _unchecked(
        db,
        "UPDATE jobs SET context=context||jsonb_build_object('vm',$2::jsonb) "
        "WHERE id=$1",
        owner,
        json.dumps(fresh),
    )
    ask = controller._query_http

    async def answer(
        job_id, timeout=5.0, provision_generation=None, *, any_generation=False, **asked
    ):
        there = controller.identity["generation"]
        seen = await ask(job_id, timeout, there, **asked)
        if seen is None or provision_generation == there:
            return seen
        if not controller.vm_present:
            return seen | {"provision_generation": provision_generation}
        return seen if any_generation else None

    monkeypatch.setattr(controller, "_query_http", answer)
    return fresh


async def _is_still_there(db, monkeypatch, lane, why):
    """The receipt says that the VM's processes stopped. The VM is not gone."""
    owner, controller, guest, dispatcher = await _silent_job(db, monkeypatch, lane)
    await _no_worker_has_it(db, owner)
    guest.says = "stops"
    if why == "never sent":
        controller.before_delete = AsyncMock(side_effect=Killed)
        with pytest.raises(Killed):
            await _for(600, dispatcher)
        controller.before_delete = None
    else:
        controller.accepts = why != "refused"
        controller.terminating = 10**6
        await _for(600, dispatcher)
    if why == "no answer":
        controller.terminating = 0
        controller.hides = {"_identity_authenticated"}
    assert await _receipt(db, owner, controller.identity)
    await _ends(db, owner, "failed")
    await _older_resume(db, owner)
    return owner, controller, Reaper(db, dispatcher.clock, controller)


@pytest.mark.asyncio
@BOTH
@pytest.mark.parametrize("now", ["no VM", "another VM"])
@pytest.mark.parametrize("why", ["never sent", "refused", "terminating", "no answer"])
async def test_a_recycle_stays_open_while_the_earlier_vm_is_still_there(
    db, monkeypatch, tmp_path, caplog, lane, why, now
):
    owner, controller, reaper = await _is_still_there(db, monkeypatch, lane, why)
    if now == "another VM":
        # Its create fails on the name.
        await _next_vm(db, owner, monkeypatch, controller, status="failed")
    sent = list(controller.deletes)
    caplog.clear()

    with caplog.at_level(logging.WARNING):
        await reaper.tick()
        assert _warnings(caplog, str(owner)) == []
        await _is_an_hour_old(db, owner)
        for _ in range(3):
            await reaper.tick()

    assert await _open_admissions(db, owner) == [(RECYCLE, None)]
    [line] = _warnings(caplog, str(owner))
    if why == "no answer":
        assert "did not say whether its VM is gone" in line
    else:
        uid = controller.identity["vm_uid"]
        assert f"VM agent-vm-{owner} (UID {uid})" in line and "by hand" in line
    assert not [r for r in caplog.records if r.levelno >= logging.ERROR]
    with pytest.raises(HTTPException) as refused:
        await _click_resume(db, tmp_path, owner)
    assert refused.value.status_code == 409
    if now == "no VM":
        # Its delete was never sent, or not taken: nothing here stops it any more.
        left = why in {"never sent", "refused"}
        assert refused.value.detail == (
            vm_provisioning_cleanup.OLD_VM_IS_LEFT
            if left
            else vm_provisioning_cleanup.VM_CLEANUP_IS_OPEN
        )

    # It goes, or an operator takes it away.
    controller.vm_present, controller.terminating = False, 0
    controller.hides = set()
    await reaper.tick()

    assert await _admissions(db, owner) == [(RECYCLE, "completed")]
    assert controller.deletes == sent and controller.disk_present
    if now == "no VM":
        assert (await _click_resume(db, tmp_path, owner))["status"] == "queued"


@pytest.mark.asyncio
@pytest.mark.parametrize("disk", ["stays", "goes", "unread"])
async def test_the_operator_is_told_when_the_disk_can_go_with_the_vm(
    db, monkeypatch, caplog, disk
):
    owner, controller, reaper = await _is_still_there(
        db, monkeypatch, "pinned", "never sent"
    )
    controller.owns_disk = disk == "goes"
    if disk == "unread":
        controller.hides = {"rootdisk_outlives_vm"}
    await _is_an_hour_old(db, owner)
    caplog.clear()

    await reaper.tick()

    [line] = _warnings(caplog, str(owner))
    assert ("copy its files out first" in line) == (disk != "stays")


@pytest.mark.asyncio
async def test_a_missing_answer_does_not_use_up_the_report(db, monkeypatch, caplog):
    owner, controller, reaper = await _is_still_there(
        db, monkeypatch, "pinned", "no answer"
    )
    controller.vm_present = True
    await _is_an_hour_old(db, owner)
    caplog.clear()

    async def says(answers):
        controller.hides = set() if answers else {"_identity_authenticated"}
        before = len(_warnings(caplog, str(owner)))
        await reaper.tick()
        return ["by hand" in line for line in _warnings(caplog, str(owner))[before:]]

    assert await says(False) == []
    assert await says(True) == [True]
    assert await says(False) == []
    assert await says(False) == [False]
    assert await says(False) == [] and await says(True) == []


@pytest.mark.asyncio
@BOTH
async def test_a_waiting_job_does_not_go_on_while_the_earlier_vm_is_still_there(
    db, monkeypatch, tmp_path, lane
):
    """An older version resumed it, and somebody held it before it had its next VM."""
    owner, controller, reaper = await _is_still_there(
        db, monkeypatch, lane, "never sent"
    )
    await _unchecked(db, "UPDATE jobs SET status='paused' WHERE id=$1", owner)
    assert await db.hold_paused_job(str(owner), paused_by=None, reason="p")
    before = await db.get_job(str(owner))

    async def refused():
        with pytest.raises(HTTPException) as error:
            await _click_resume(db, tmp_path, owner)
        said = vm_provisioning_cleanup.OLD_VM_IS_LEFT
        assert (error.value.status_code, error.value.detail) == (409, said)
        assert not await db.queue_job_for_resume(str(owner), {})
        assert await db.get_job(str(owner)) == before

    await refused()
    await reaper.tick()
    assert await _open_admissions(db, owner) == [(RECYCLE, None)]
    await refused()

    controller.vm_present = False
    await reaper.tick()

    assert await _admissions(db, owner) == [(RECYCLE, "completed")]
    assert controller.deletes == [] and controller.disk_present
    assert (await _click_resume(db, tmp_path, owner))["status"] == "queued"


async def _the_answer_was_lost(db, owner, missing):
    """Nobody wrote into the record which VM, or which disk, its create had made."""
    await _unchecked(
        db,
        "UPDATE jobs SET context=context#-ARRAY['last_vm',$2::text] WHERE id=$1",
        owner,
        missing,
    )


@pytest.mark.asyncio
@BOTH
@pytest.mark.parametrize(
    "missing", ["vm_uid", "rootdisk_pvc_uid", "identity_authenticated"]
)
@pytest.mark.parametrize("now", ["ended", "waits", "another VM"])
async def test_a_record_without_the_uids_does_not_keep_its_recycle_open(
    db, monkeypatch, tmp_path, caplog, lane, missing, now
):
    """Which VM it was stays unknown. That none is there any more is enough."""
    owner, controller, reaper = await _is_still_there(
        db, monkeypatch, lane, "never sent"
    )
    await _the_answer_was_lost(db, owner, missing)
    if now == "waits":
        await _unchecked(db, "UPDATE jobs SET status='paused' WHERE id=$1", owner)
        assert await db.hold_paused_job(str(owner), paused_by=None, reason="p")
    elif now == "another VM":
        await _next_vm(db, owner, monkeypatch, controller, status="failed")
    await _is_an_hour_old(db, owner)
    caplog.clear()

    with caplog.at_level(logging.WARNING):
        await reaper.tick()

    assert await _open_admissions(db, owner) == [(RECYCLE, None)]
    [line] = _warnings(caplog, str(owner))
    assert f"VM agent-vm-{owner}" in line and "by hand" in line
    assert "None" not in line
    with pytest.raises(HTTPException) as refused:
        await _click_resume(db, tmp_path, owner)
    assert refused.value.status_code == 409

    # An operator deletes it.
    controller.vm_present = False
    await reaper.tick()

    assert await _admissions(db, owner) == [(RECYCLE, "completed")]
    assert controller.deletes == [] and controller.disk_present
    assert not [r for r in caplog.records if r.levelno >= logging.ERROR]
    if now != "another VM":
        assert (await _click_resume(db, tmp_path, owner))["status"] == "queued"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "why", ["another VM", "its machine", "no answer", "no proof", "a charge"]
)
async def test_such_a_recycle_stays_open_while_something_may_be_left(
    db, monkeypatch, why
):
    owner, controller, reaper = await _is_still_there(
        db, monkeypatch, "pinned", "never sent"
    )
    await _the_answer_was_lost(db, owner, "vm_uid")
    controller.vm_present = why == "another VM"
    if why == "another VM":
        # Perhaps the same one: the record does not say which it was.
        made = str(uuid4())
        controller.identity = controller.identity | {"generation": made}
        await _next_vm(
            db,
            owner,
            monkeypatch,
            controller,
            status="ready",
            provision_generation=made,
        )
    elif why == "its machine":
        controller.terminating = 10**6
    elif why == "no answer":
        controller.hides = {"_identity_authenticated"}
    elif why == "no proof":
        await _unchecked(
            db,
            "DELETE FROM managed_repository_process_zero_receipts WHERE owner_id=$1",
            owner,
        )
    elif why == "a charge":
        await _has_a_charge(db, owner)

    for _ in range(2):
        await reaper.tick()

    assert await _open_admissions(db, owner) == [(RECYCLE, None)]


@pytest.mark.asyncio
async def test_an_old_recovery_without_the_uids_is_closed_as_a_recycle(db, monkeypatch):
    """So that a Delete may purge the disk later. Not while the older version may
    still be at it."""
    owner, controller, reaper = await _is_still_there(
        db, monkeypatch, "pinned", "never sent"
    )
    await _the_answer_was_lost(db, owner, "vm_uid")
    await _unchecked(
        db,
        "UPDATE vm_workspace_cleanup_admissions SET source=$2 "
        "WHERE owner_id=$1 AND completed_at IS NULL",
        owner,
        OLD_RECOVERY,
    )
    controller.vm_present = False

    await reaper.tick()
    assert await _open_admissions(db, owner) == [(OLD_RECOVERY, None)]
    await _is_an_hour_old(db, owner)
    await reaper.tick()

    assert await _admissions(db, owner) == [(RECYCLE, "completed")]


@pytest.mark.asyncio
async def test_the_recycle_of_the_current_vm_is_not_taken_for_one_without_the_uids(
    db, monkeypatch
):
    """The record of the current VM has to say that it is over: a Resume reads it."""
    owner, controller, guest, dispatcher = await _silent_job(db, monkeypatch)
    await _no_worker_has_it(db, owner)
    guest.says = "stops"
    controller.before_delete = AsyncMock(side_effect=Killed)
    with pytest.raises(Killed):
        await _for(600, dispatcher)
    controller.before_delete = None
    await _ends(db, owner, "failed")
    await _an_earlier_vm(db, owner)
    controller.vm_present = False
    ask = controller._query_http

    async def answer(job_id, timeout=5.0, provision_generation=None, **asked):
        seen = await ask(job_id, timeout, controller.identity["generation"], **asked)
        return seen | {"provision_generation": provision_generation}

    monkeypatch.setattr(controller, "_query_http", answer)

    await Reaper(db, dispatcher.clock, controller).tick()

    assert await _admissions(db, owner) == [(RECYCLE, "completed")]
    vm = await _vm(db, owner)
    assert (vm["status"], vm["retirement_cleanup_pending"]) == ("deleted", False)


async def _is_not_named(db, owner, missing):
    """The same for the VM that the Job has now."""
    await _unchecked(
        db,
        "UPDATE jobs SET context=context#-ARRAY['vm',$2::text] WHERE id=$1",
        owner,
        missing,
    )


UIDS = ["vm_uid", "rootdisk_pvc_uid", "identity_authenticated"]
STATE = pytest.mark.parametrize("ended", [False, True], ids=["waits", "ended"])


@pytest.mark.asyncio
@STATE
@BOTH
@pytest.mark.parametrize("missing", UIDS)
async def test_a_vm_that_is_slow_to_go_is_known_until_it_is_gone(
    db, monkeypatch, tmp_path, lane, ended, missing
):
    """Which VM it was is read from the controller when its clean-up is admitted. Once
    it is gone nobody can say it."""
    owner, controller, guest, dispatcher = await _silent_job(db, monkeypatch, lane)
    await _no_worker_has_it(db, owner)
    await _is_not_named(db, owner, missing)
    guest.says, controller.terminating = "stops", 3
    await _ticks_until(_stopped(controller), dispatcher)
    assert await _open_admissions(db, owner) == [(RECYCLE, None)]
    if ended:
        await _ends(db, owner, "failed")

    await _ticks_until(
        _settled(db, owner),
        dispatcher,
        Reaper(db, dispatcher.clock, controller),
        limit_s=1800,
    )

    vm = await _vm(db, owner)
    assert (vm["status"], vm["rootdisk"]) == ("deleted", "kept")
    assert vm["rootdisk_pvc_uid"] == controller.identity["pvc_uid"]
    assert not vm["retirement_cleanup_pending"]
    assert controller.deletes == [KEEP]
    if ended:
        assert (await _click_resume(db, tmp_path, owner))["status"] == "queued"
    else:
        await _is_replaced(db, owner, controller)


async def _stuck(db, monkeypatch, lane, missing="vm_uid", *, disk="stays"):
    """The same with a version that did not write down which VM it was."""
    owner, controller, guest, dispatcher = await _silent_job(db, monkeypatch, lane)
    await _no_worker_has_it(db, owner)
    controller.owns_disk = disk == "goes"
    guest.says, controller.terminating = "stops", 10**6
    await _ticks_until(_stopped(controller), dispatcher)
    await _is_not_named(db, owner, missing)
    controller.terminating = 0
    return owner, controller, dispatcher


@pytest.mark.asyncio
@STATE
@BOTH
@pytest.mark.parametrize("disk", ["stays", "goes"])
async def test_a_job_whose_vm_nobody_can_name_any_more_comes_free(
    db, monkeypatch, tmp_path, caplog, lane, ended, disk
):
    owner, controller, dispatcher = await _stuck(db, monkeypatch, lane, disk=disk)
    if ended:
        await _ends(db, owner, "failed")

    with caplog.at_level(logging.ERROR):
        await _ticks_until(
            _settled(db, owner),
            dispatcher,
            Reaper(db, dispatcher.clock, controller),
            limit_s=1800,
        )

    assert await _admissions(db, owner) == [(RECYCLE, "completed")]
    assert not [r for r in caplog.records if r.levelno >= logging.ERROR]
    vm = await _vm(db, owner)
    assert vm["status"] == "deleted" and not vm["retirement_cleanup_pending"]
    assert not vm["retirement_last_result"]
    if disk == "stays":
        assert vm["rootdisk"] == "kept"
        assert vm["rootdisk_pvc_uid"] == controller.identity["pvc_uid"]
    else:
        assert vm["rootdisk"] == "gone"
    if ended:
        assert (await _click_resume(db, tmp_path, owner))["status"] == "queued"
    elif disk == "stays":
        assert str(owner) in await _offered(db)
        assert await dispatcher.decision() == dispatch_guards.VM_PROVISION
    else:
        await _waits_for_its_person(db, owner)


@pytest.mark.asyncio
@STATE
@pytest.mark.parametrize("why", ["its machine", "another VM", "no answer", "no proof"])
async def test_it_waits_while_something_of_that_vm_may_be_left(
    db, monkeypatch, why, ended
):
    owner, controller, dispatcher = await _stuck(db, monkeypatch, "pinned")
    if why == "its machine":
        controller.terminating = 10**6
    elif why == "no answer":
        controller.hides = {"_identity_authenticated"}
    elif why == "no proof":
        await _unchecked(
            db,
            "DELETE FROM managed_repository_process_zero_receipts WHERE owner_id=$1",
            owner,
        )
    elif why == "another VM":
        ask = controller._query_http
        there = {"provision_generation": str(uuid4()), "vm_uid": str(uuid4())}

        async def answer(*args, any_generation=False, **asked):
            return await ask(*args, **asked) | (there if any_generation else {})

        monkeypatch.setattr(controller, "_query_http", answer)
    if ended:
        await _ends(db, owner, "failed")

    await _for(1800, dispatcher, Reaper(db, dispatcher.clock, controller))

    assert await _open_admissions(db, owner) == [(RECYCLE, None)]
    assert (await _vm(db, owner)).get("rootdisk") is None


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "current", ["one answer is missing", "its stop is not proven", "it is gone"]
)
async def test_the_recycle_of_the_current_vm_is_not_closed_as_an_earlier_one(
    db, monkeypatch, current
):
    """The Job had an earlier VM that nobody can name either."""
    owner, controller, dispatcher = await _stuck(db, monkeypatch, "pinned")
    generation = controller.identity["generation"]
    await _ends(db, owner, "failed")
    if current == "its stop is not proven":
        await _unchecked(
            db,
            "DELETE FROM managed_repository_process_zero_receipts WHERE owner_id=$1",
            owner,
        )
    earlier = await _an_earlier_vm(db, owner)
    ask, silent = controller._query_http, [True]

    async def answer(job_id, timeout=5.0, provision_generation=None, **asked):
        if (
            current == "one answer is missing"
            and provision_generation == generation
            and silent
        ):
            silent.clear()
            return None
        seen = await ask(job_id, timeout, generation, **asked)
        return seen | {"provision_generation": provision_generation}

    monkeypatch.setattr(controller, "_query_http", answer)
    before = await _vm(db, owner)
    reaper = Reaper(db, dispatcher.clock, controller)

    await reaper.tick()

    if current != "it is gone":
        assert await _open_admissions(db, owner) == [(RECYCLE, None)]
        assert await _vm(db, owner) == before
    if current == "its stop is not proven":
        return
    await reaper.tick()
    assert await _admissions(db, owner) == [(RECYCLE, "completed")]
    vm = await _vm(db, owner)
    assert (vm["status"], vm["retirement_cleanup_pending"]) == ("deleted", False)
    assert (await _context(db, owner))["last_vm"]["provision_generation"] == earlier


async def _an_earlier_vm(db, owner):
    """Its record has no UID, and its processes stopped."""
    earlier = str(uuid4())
    await _unchecked(
        db,
        "INSERT INTO managed_repository_process_zero_receipts"
        "(owner_kind,owner_id,scope,provisioner,runtime_incarnation) "
        "VALUES('job',$1,'vm','vm',$2)",
        owner,
        earlier,
    )
    await _unchecked(
        db,
        "UPDATE jobs SET context=context||jsonb_build_object('last_vm',$2::jsonb) "
        "WHERE id=$1",
        owner,
        json.dumps({"status": "deleted", "provision_generation": earlier}),
    )
    return earlier


async def _has_a_charge(db, owner):
    """Only the exact clean-up of a VM gives it back."""
    await _unchecked(
        db,
        "INSERT INTO vm_resource_reservations(id,request_id,revision,cluster_id,"
        "policy_digest,node_uid,node_name,cpu_millicores,memory_bytes,kvm_devices,"
        "snapshot_id,snapshot_digest) SELECT gen_random_uuid(),request_id,1,'c',"
        "'sha256:'||repeat('a',64),gen_random_uuid(),'n',1,1,1,gen_random_uuid(),"
        "'sha256:'||repeat('a',64) FROM vm_creation_retries WHERE job_id=$1",
        owner,
    )
    assert await db.fetchval("SELECT count(*) FROM vm_resource_reservations") == 1


@pytest.mark.asyncio
async def test_nobody_is_sent_to_delete_a_vm_that_is_gone(
    db, monkeypatch, tmp_path, caplog
):
    """What is still open then is its CPU and memory."""
    owner, controller, reaper = await _is_still_there(
        db, monkeypatch, "pinned", "never sent"
    )
    await _the_answer_was_lost(db, owner, "vm_uid")
    await _has_a_charge(db, owner)
    controller.vm_present = False
    await _is_an_hour_old(db, owner)
    caplog.clear()

    with caplog.at_level(logging.WARNING):
        for _ in range(2):
            await reaper.tick()

    [line] = _warnings(caplog, str(owner))
    assert "CPU and memory" in line and "by hand" not in line
    with pytest.raises(HTTPException) as refused:
        await _click_resume(db, tmp_path, owner)
    assert refused.value.status_code == 409
    assert refused.value.detail == vm_provisioning_cleanup.OLD_VM_IS_COUNTED


@pytest.mark.asyncio
async def test_the_clean_up_of_a_session_is_not_taken_for_one_of_a_job(db):
    session, identity = await _session(db)
    store = VMWorkspaceRecoveryStore(db)
    permit = await acquire_vm_cleanup_permit(
        store,
        owner_kind="thread",
        owner_id=str(session),
        identity=VMTeardownIdentity(
            identity["generation"], identity["vm_uid"], identity["pvc_uid"]
        ),
        source=OLD_RECOVERY,
        purge_disk=False,
    )

    assert permit.allowed and await store.open_lifecycle_vm_deletes() == []


@pytest.mark.asyncio
@BOTH
@pytest.mark.parametrize("same", [False, True], ids=["next", "same"])
@pytest.mark.parametrize("external", [False, True], ids=["", "external"])
async def test_the_next_vm_under_the_name_proves_that_the_earlier_is_gone(
    db, monkeypatch, lane, same, external
):
    owner, controller, clock, old = await _put_aside(db, monkeypatch, lane, "failed")
    uid = old["vm_uid"] if same else str(uuid4())
    controller.identity = controller.identity | {
        "generation": str(uuid4()),
        "vm_uid": uid,
    }
    controller.vm_present = True
    await _next_vm(
        db,
        owner,
        monkeypatch,
        controller,
        status="ready",
        provision_generation=controller.identity["generation"],
    )
    if external:
        _external(monkeypatch, controller)

    await Reaper(db, clock, controller).tick()

    assert await _admissions(db, owner) == [(RECYCLE, None if same else "completed")]
    assert controller.vm_present


@pytest.mark.asyncio
@BOTH
async def test_a_resume_after_a_pause_does_not_wait_for_an_earlier_vm(
    db, monkeypatch, tmp_path, lane
):
    """The record that was put aside says for good that its VM is replaced."""
    owner, controller, clock, old = await _put_aside(db, monkeypatch, lane, "failed")
    assert old["retirement_cleanup_pending"] is True
    await Reaper(db, clock, controller).tick()
    assert (await _click_resume(db, tmp_path, owner))["status"] == "queued"
    assert (await _context(db, owner))["last_vm"] == old
    assert await db.hold_paused_job(str(owner), paused_by=None, reason="p")

    assert (await _click_resume(db, tmp_path, owner))["status"] == "queued"


async def _opens_the_editor(db, owner, identity):
    await _unchecked(
        db,
        "INSERT INTO vm_idle_access_leases(owner_kind,owner_id,provision_generation,"
        "vm_uid,kind,claimed_by,expires_at,max_expires_at) VALUES('job',$1,"
        "$2::text::uuid,$3::text::uuid,'ide','x',now()+interval '1 hour',"
        "now()+interval '1 day')",
        owner,
        identity["generation"],
        identity["vm_uid"],
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("source", [RECYCLE, OLD_RECOVERY])
@pytest.mark.parametrize("why", ["editor", "refused"])
async def test_a_recycle_that_may_not_go_on_is_named_with_its_reason(
    db, monkeypatch, caplog, source, why
):
    """A person who has the editor open is no fault: it goes on when they are done."""
    if source == RECYCLE:
        owner, controller, guest, dispatcher = await _silent_job(db, monkeypatch)
    else:
        owner, controller, guest, dispatcher = await _left_open(db, monkeypatch)
    clock = dispatcher.clock
    await _ends(db, owner, "failed")
    await _is_an_hour_old(db, owner)
    if why == "editor":
        await _opens_the_editor(db, owner, controller.identity)
    else:
        monkeypatch.setattr(
            vm_workspace_recovery_store,
            "acquire_vm_cleanup_permit",
            AsyncMock(
                return_value=CleanupPermit(
                    allowed=False, reason="workspace_hold_committed"
                )
            ),
        )
    reaper = Reaper(db, clock, controller)
    caplog.clear()

    with caplog.at_level(logging.WARNING):
        for _ in range(3):
            await reaper.tick()

    assert not [r for r in caplog.records if r.levelno >= logging.ERROR]
    assert await _open_admissions(db, owner) == [(source, None)]
    lines = _warnings(caplog, str(owner))
    if why == "refused":
        assert len(lines) == 1 and "workspace_hold_committed" in lines[0]
        return
    assert lines == []
    await _unchecked(
        db, "UPDATE vm_idle_access_leases SET closed_at=now() WHERE owner_id=$1", owner
    )
    guest.says = "stops"
    await _for(600, dispatcher, reaper)
    assert await _open_admissions(db, owner) == []


async def _click_assign(db, owner):
    """An admin's Assign. It may not get as far as the workspace."""
    never = AsyncMock(side_effect=AssertionError("the Job may not start"))
    return await JobAssignmentOperations(
        SimpleNamespace(
            store=db,
            logger=logging.getLogger("test"),
            guard_completion_control=AsyncMock(),
            prepare_job_workspace_runtime=never,
        )
    ).assign(str(owner), str(uuid4()))


@pytest.mark.asyncio
@pytest.mark.parametrize("how", ["failed", None])
async def test_an_admin_cannot_start_it_on_the_old_vm_either(db, monkeypatch, how):
    owner, *_rest = await _silent_job(db, monkeypatch)
    if how is not None:
        await _ends(db, owner, how)

    with pytest.raises(HTTPException) as refused:
        await _click_assign(db, owner)

    assert refused.value.status_code == 409
    assert ("still stopping" if how else "still replacing") in refused.value.detail


@pytest.mark.asyncio
@pytest.mark.parametrize("step", ["silent", "stopped", "freed"])
async def test_a_delete_at_each_step_never_starts_a_new_vm(db, monkeypatch, step):
    owner, controller, guest, dispatcher = await _silent_job(db, monkeypatch)
    if step != "silent":
        await _ticks_until(_stopped(controller), dispatcher)
    if step == "freed":
        await _ticks_until(_freed(db, owner), dispatcher)
    the_row_may_go(db, monkeypatch)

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


@pytest.mark.asyncio
@pytest.mark.parametrize("later", [30, 200, 430, 740, 1000])
async def test_a_job_that_reports_later_is_in_the_same_outage(db, monkeypatch, later):
    """The others are asked every five minutes by then, and not when it is."""
    owner, controller, guest, first = await _silent_job(db, monkeypatch)
    other, controller_2, second = await _another_silent_job(
        db, monkeypatch, first.clock
    )
    await _for(later, first, second)
    third_owner, controller_3, third = await _another_silent_job(
        db, monkeypatch, first.clock
    )
    everybody = (first, second, third)

    await _for(600, *everybody)

    assert controller.deletes == controller_2.deletes == controller_3.deletes == []
    guest.says = "stops"

    async def all_free():
        return all([await _freed(db, d.owner)() for d in everybody])

    await _ticks_until(all_free, *everybody)
    for job, vm in (
        (owner, controller),
        (other, controller_2),
        (third_owner, controller_3),
    ):
        assert await _marker(db, job) is None
        await _is_replaced(db, job, vm)


@pytest.mark.asyncio
@pytest.mark.parametrize("answer", ["stops", "refuses"])
@pytest.mark.parametrize("later", [30, 200, 430, 740, 1000])
async def test_an_outage_that_is_over_does_not_keep_a_dead_vm(
    db, monkeypatch, later, answer
):
    """The network came back before this Job reported, or soon after it."""
    _owner, controller, guest, first = await _silent_job(db, monkeypatch)
    _other, controller_2, second = await _another_silent_job(
        db, monkeypatch, first.clock
    )
    first.guest = second.guest = guest
    await _for(later - 15, first, second)
    first.says = second.says = answer
    await _for(15, first, second)
    guest.says = "silent"
    _third, controller_3, third = await _another_silent_job(
        db, monkeypatch, first.clock
    )
    third.guest, third.says = guest, "silent"

    silent_for = await _ticks_until(_stopped(controller_3), first, second, third)

    # Asked every five minutes at the most, each of them once more.
    assert 180 <= silent_for <= 2 * (300 + TICK_S)
    if answer == "refuses":
        assert controller.deletes == controller_2.deletes == []


@pytest.mark.asyncio
async def test_a_fault_of_ours_is_no_answer_for_the_others(db, monkeypatch):
    owner, controller, guest, first = await _silent_job(db, monkeypatch)
    _other, controller_2, second = await _another_silent_job(
        db, monkeypatch, first.clock
    )
    third_owner, controller_3, third = await _another_silent_job(
        db, monkeypatch, first.clock
    )
    for dispatcher in (first, second, third):
        dispatcher.guest, dispatcher.says = guest, "silent"
    third.says = "fault"

    await _for(1500, first, second, third)

    assert controller.deletes == controller_2.deletes == controller_3.deletes == []


# --- a person pauses the Job meanwhile ---------------------------------------


@pytest.mark.asyncio
@LANES
@pytest.mark.parametrize("says", ["silent", "stops"])
async def test_a_pause_does_not_leave_the_vm_half_replaced(
    db, monkeypatch, tmp_path, lane, says
):
    owner, controller, guest, dispatcher = await _silent_job(db, monkeypatch, lane)
    assert await _pause(db, owner)
    await _for(30, dispatcher)
    before = await _context(db, owner)

    # Nobody drops the record of a VM that may still run.
    with pytest.raises(HTTPException) as refused:
        await _click_resume(db, tmp_path, owner)
    assert refused.value.status_code == 409
    assert "still replacing the VM" in refused.value.detail
    assert await _context(db, owner) == before

    guest.says = says
    await _ticks_until(_freed(db, owner), dispatcher)

    # Up to here, and no new VM while a person holds the Job.
    vm = await _vm(db, owner)
    assert vm["rootdisk"] == "kept" and controller.disk_present
    assert controller.deletes == [KEEP]
    assert await _open_admissions(db, owner) == []
    context = await _context(db, owner)
    assert context[OPERATOR_PAUSE_HOLD_CONTEXT_KEY]["source"] == "public_pause"
    assert str(owner) not in await _offered(db)

    result = await _click_resume(db, tmp_path, owner)

    assert result["status"] == "queued"
    assert str(owner) in await _offered(db)


@pytest.mark.asyncio
@LANES
async def test_a_resume_meanwhile_says_to_try_again(db, monkeypatch, tmp_path, lane):
    owner, _controller, _guest, _dispatcher = await _silent_job(db, monkeypatch, lane)
    before = await db.get_job(str(owner))

    with pytest.raises(HTTPException) as refused:
        await _click_resume(db, tmp_path, owner)

    assert refused.value.status_code == 409
    assert "still replacing the VM" in refused.value.detail
    assert "Try again" in refused.value.detail
    assert await db.get_job(str(owner)) == before


@pytest.mark.asyncio
@BOTH
async def test_a_vm_that_nobody_can_ask_is_named_after_an_hour(
    db, monkeypatch, tmp_path, caplog, lane
):
    owner, controller, guest, dispatcher = await _silent_job(
        db, monkeypatch, lane, says="fault"
    )

    def named():
        return _warnings(caplog, "nobody could ask it")

    with caplog.at_level(logging.WARNING):
        await _for(1800, dispatcher)

        page = await _page(db, owner)
        assert page == vm_provisioning_cleanup.VM_CANNOT_BE_ASKED
        assert "operator" in page
        with pytest.raises(HTTPException) as refused:
            await _click_resume(db, tmp_path, owner)
        assert (refused.value.status_code, refused.value.detail) == (409, page)
        assert named() == []

        await _for(3 * 3600, dispatcher)

    [line] = named()
    assert str(owner) in line and "OSError ENETUNREACH" in line
    assert controller.deletes == [] and await _page(db, owner) == page

    # The route is back, and the guest is silent.
    guest.says = "silent"
    await _ticks_until(_stopped(controller), dispatcher)

    assert REPLACED in await _page(db, owner)
    assert not (await _vm(db, owner)).get("guest_not_asked")


@pytest.mark.asyncio
@BOTH
async def test_an_open_delete_is_named_and_not_a_replacement(
    db, monkeypatch, tmp_path, lane
):
    owner, controller, _guest, dispatcher = await _silent_job(db, monkeypatch, lane)
    await _no_worker_has_it(db, owner)
    the_row_may_go(db, monkeypatch)
    with pytest.raises(HTTPException) as unproven:
        await _delete_by_person(db, controller, owner)
    assert unproven.value.status_code == 503
    job = await db.get_job(str(owner))
    if job["status"] == "paused":
        # At once, before a pass of the dispatcher has seen it.
        with pytest.raises(HTTPException) as refused:
            await _click_resume(db, tmp_path, owner)
        assert refused.value.status_code == 409
        assert refused.value.detail == vm_provisioning_cleanup.VM_IS_BEING_DELETED
        await _for(600, dispatcher)
        assert await _page(db, owner) == refused.value.detail
        # The Job's own end has the same source, without the note of a Delete.
        await _set_vm(db, owner, deleted_by_person=None, stop_without_guest=None)
        assert not await db.job_vm_delete_open(str(owner))
    else:
        assert (job["status"], job["error_message"]) == ("cancelled", None)


@pytest.mark.asyncio
@pytest.mark.parametrize("why", ["external", "only disk"])
async def test_a_resume_names_what_a_person_can_do(db, monkeypatch, tmp_path, why):
    """To try again would not help there."""
    if why == "external":
        owner, controller = await _running_job(db, monkeypatch, "pinned")
        _external(monkeypatch, controller)
        Clock(monkeypatch)
        Guest(monkeypatch).says = "silent"
        await _report(db, owner, "pinned")
    else:
        owner, _controller, _guest, dispatcher = await _left_open(
            db, monkeypatch, disk="goes"
        )
        await dispatcher.tick()

    with pytest.raises(HTTPException) as refused:
        await _click_resume(db, tmp_path, owner)

    assert refused.value.status_code == 409
    assert refused.value.detail == await _page(db, owner)
    assert ("operator" if why == "external" else "Deleting") in refused.value.detail


@pytest.mark.asyncio
@pytest.mark.parametrize("lane", ["pinned", "stateless"])
@pytest.mark.parametrize("says", ["silent", "stops"])
async def test_the_real_dispatcher_goes_on_for_a_held_job_and_starts_nothing(
    db, monkeypatch, lane, says
):
    owner, controller, guest, dispatcher = await _silent_job(db, monkeypatch, lane)
    assert await _pause(db, owner)
    guest.says = says
    monkeypatch.setattr(job_dispatcher, "time", vm_provisioner_module.time)
    deps = _dispatcher_deps(db, controller)

    while not await _freed(db, owner)():
        assert dispatcher.passed < 3600
        dispatcher.clock.now += TICK_S
        await _dispatch(deps)
    for _ in range(5):
        dispatcher.clock.now += TICK_S
        await _dispatch(deps)

    assert (await _vm(db, owner))["rootdisk"] == "kept"
    assert controller.deletes == [KEEP]
    assert (await db.get_job(str(owner)))["status"] == "paused"
    controller.create_vm.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("lane", ["pinned", "stateless"])
async def test_a_job_whose_worker_was_lost_is_not_offered_for_it(db, monkeypatch, lane):
    """Nobody knows what that worker still does in the VM: a person decides."""
    owner, *_rest = await _silent_job(db, monkeypatch, lane)
    assert await _pause(db, owner)
    assert str(owner) in await _offered(db)

    await db.execute(
        "UPDATE jobs SET context=context||"
        "jsonb_build_object('_worker_execution_hold',jsonb_build_object('version',1)) "
        "WHERE id=$1",
        owner,
    )

    assert str(owner) not in await _offered(db)


@pytest.mark.asyncio
@pytest.mark.parametrize("paused", [True, False])
async def test_a_pause_after_the_dispatcher_read_the_job_starts_no_vm(
    db, monkeypatch, paused
):
    """The last look before a VM is made is at the row as it is now."""
    owner, controller, guest, dispatcher = await _silent_job(db, monkeypatch)
    guest.says = "stops"
    await _ticks_until(_freed(db, owner), dispatcher)
    deps = _dispatcher_deps(db, controller)
    read = db.get_dispatchable_jobs

    async def then_paused(**kwargs):
        jobs = await read(**kwargs)
        if paused:
            await _pause(db, owner)
        return jobs

    monkeypatch.setattr(db, "get_dispatchable_jobs", then_paused)

    await _dispatch(deps)

    context = await _context(db, owner)
    assert (OPERATOR_PAUSE_HOLD_CONTEXT_KEY in context) is paused
    # Without the pause this dispatcher does make the next VM.
    assert controller.create_vm.await_count == (not paused)


@pytest.mark.asyncio
@LANES
@pytest.mark.parametrize("step", ["silent", "stopped", "freed"])
async def test_a_delete_of_a_paused_job_ends_too(db, monkeypatch, lane, step):
    owner, controller, _guest, dispatcher = await _silent_job(db, monkeypatch, lane)
    assert await _pause(db, owner)
    if step != "silent":
        await _ticks_until(_stopped(controller), dispatcher)
    if step == "freed":
        await _ticks_until(_freed(db, owner), dispatcher)

    await _ticks_until(_person_deletes(db, monkeypatch, controller, owner), dispatcher)

    assert not controller.vm_present and not controller.disk_present


@pytest.mark.asyncio
async def test_a_worker_does_not_take_a_job_whose_vm_is_replaced(db, monkeypatch):
    """A message for the Job queues it. The old VM may still work."""
    owner, _controller, guest, dispatcher = await _silent_job(
        db, monkeypatch, "stateless"
    )
    queue = (
        "UPDATE run_queue SET state='queued',leased_by=NULL,leased_until=NULL,"
        "run_after=now() WHERE unit_id=$1"
    )
    await _unchecked(db, queue, owner)
    tries = "SELECT attempts_since_completion FROM run_queue WHERE unit_id=$1"
    before = await db.fetchval(tries, owner)

    assert await claim_worker_batch(db, pod_name="worker") is None

    assert (await db.get_job(str(owner)))["status"] == "paused"
    assert await db.fetchval(tries, owner) == before
    assert (
        await db.fetchval("SELECT state FROM run_queue WHERE unit_id=$1", owner)
        == "done"
    )
    guest.says = "stops"
    await _ticks_until(_freed(db, owner), dispatcher)
    await _unchecked(db, queue, owner)
    assert await claim_worker_batch(db, pod_name="worker")


@pytest.mark.asyncio
@pytest.mark.parametrize("disk", ["stays", "goes"])
async def test_a_late_report_of_an_old_agent_says_nothing_about_the_new_vm(
    db, monkeypatch, disk
):
    """With completion commands off nothing else asks who reports."""
    owner, controller = await _running_job(db, monkeypatch, "pinned")
    controller.owns_disk = disk == "goes"
    Clock(monkeypatch)
    Guest(monkeypatch).says = "silent"
    before = await db.get_job(str(owner))

    with pytest.raises(HTTPException) as refused:
        await _report(db, owner, "pinned", agent_id=uuid4())

    assert refused.value.status_code == 409
    after = await db.get_job(str(owner))
    assert after["status"] == "processing" and after["context"] == before["context"]
    assert after["assigned_agent_id"] == before["assigned_agent_id"]
    assert await _open_admissions(db, owner) == []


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
    owner, _controller, dispatcher = await _lost(db, monkeypatch, lane)

    await _ticks_until(_freed(db, owner), dispatcher)

    assert await _open_admissions(db, owner) == []
    assert (await _vm(db, owner))["rootdisk"] == "gone"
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


async def _lost(db, monkeypatch, lane="pinned"):
    """A Job whose VM and disk somebody deleted, before the pass that sees it."""
    owner, controller = await _running_job(db, monkeypatch, lane)
    clock, guest = Clock(monkeypatch), Guest(monkeypatch)
    guest.says = "silent"
    await controller.query_status(str(owner))
    controller.vm_present = controller.disk_present = False
    await _report(db, owner, lane)
    return owner, controller, Dispatcher(db, clock, owner, controller)


async def _waits_for_its_person(db, owner):
    job, context = await db.get_job(str(owner)), await _context(db, owner)
    assert job["status"] == "paused"
    hold = context[OPERATOR_PAUSE_HOLD_CONTEXT_KEY]
    assert hold["source"] == "workspace_recovery_unavailable"
    assert "its disk with the files too" in job["error_message"]
    assert context["vm"]["rootdisk"] == "gone"
    assert context["vm"]["retirement_cleanup_pending"] is False
    assert str(owner) not in await _offered(db)


@pytest.mark.asyncio
@LANES
@pytest.mark.parametrize("dies", ["before", "after"])
async def test_a_crash_while_the_loss_is_written_leaves_nothing_half_done(
    db, monkeypatch, tmp_path, lane, dies
):
    owner, _controller, dispatcher = await _lost(db, monkeypatch, lane)
    hold, died = db.hold_paused_job, []

    async def killed(*args, **kwargs):
        if died:
            return await hold(*args, **kwargs)
        died.append(1)
        if dies == "after":
            await hold(*args, **kwargs)
        raise Killed

    monkeypatch.setattr(db, "hold_paused_job", killed)
    with pytest.raises(Killed):
        await _for(3600, dispatcher)
    # Whoever looks now sees all of it or nothing.
    vm = await _vm(db, owner)
    assert vm["retirement_cleanup_pending"] is (dies == "before")
    context = await _context(db, owner)
    assert (OPERATOR_PAUSE_HOLD_CONTEXT_KEY in context) is (dies == "after")

    await _for(600, dispatcher)

    await _waits_for_its_person(db, owner)
    assert (await _click_resume(db, tmp_path, owner))["status"] == "queued"
    assert str(owner) in await _offered(db)


@pytest.mark.asyncio
@LANES
async def test_a_person_who_paused_the_job_is_told_that_the_files_are_gone(
    db, monkeypatch, tmp_path, lane
):
    owner, _controller, dispatcher = await _lost(db, monkeypatch, lane)
    assert await _pause(db, owner)

    await _ticks_until(_freed(db, owner), dispatcher)

    await _waits_for_its_person(db, owner)
    assert (await _click_resume(db, tmp_path, owner))["status"] == "queued"
    assert await _page(db, owner) is None


@pytest.mark.asyncio
async def test_a_cancel_before_the_loss_is_written_stays_a_cancel(db, monkeypatch):
    owner, _controller, dispatcher = await _lost(db, monkeypatch)
    hold = db.hold_paused_job

    async def cancelled_first(*args, **kwargs):
        assert await db.cancel_job(str(owner))
        return await hold(*args, **kwargs)

    monkeypatch.setattr(db, "hold_paused_job", cancelled_first)

    await _ticks_until(_freed(db, owner), dispatcher)

    job, vm = await db.get_job(str(owner)), await _vm(db, owner)
    assert (job["status"], job["error_message"]) == ("cancelled", None)
    assert (vm["rootdisk"], vm["retirement_cleanup_pending"]) == ("gone", False)
    assert OPERATOR_PAUSE_HOLD_CONTEXT_KEY not in await _context(db, owner)


@pytest.mark.asyncio
@pytest.mark.parametrize("lane", ["pinned", "stateless"])
async def test_a_resume_after_the_loss_gets_a_new_disk(db, monkeypatch, tmp_path, lane):
    """The whole start, through every function of the database that guards one."""
    monkeypatch.setenv("VM_CREATION_RETRY_ENABLED", "true")
    owner, _controller, dispatcher = await _lost(db, monkeypatch, lane)
    await _ticks_until(_freed(db, owner), dispatcher)
    old = await _vm(db, owner)
    await _click_resume(db, tmp_path, owner)

    _store, begun = await _begin_next_vm(db, owner)
    assert begun["expected_pvc_uid"] is None
    assert (await _context(db, owner))["last_vm"] == old
    vm = await _the_next_vm_is_made(db, monkeypatch, owner)
    assert vm["rootdisk_pvc_uid"] != old["rootdisk_pvc_uid"]


async def _the_next_vm_is_made(db, monkeypatch, owner):
    """What the controller does with a durable creation on a new disk."""
    monkeypatch.setattr(vm_controller, "VM_PERSISTENT_ROOTDISK", True)
    [claim] = await VMCreationPreflightStore(db).claim_due(limit=1)
    resolved = resolve_creation_configuration(
        creation_controller(), claim["request"]
    ) | {"creation_retry_protocol": 1}
    admitted = await VMCreationPreflightStore(db).complete_resolution(claim, resolved)

    assert admitted["expected_pvc_uid"] is None
    generation = admitted["provision_generation"]
    monkeypatch.setattr(
        creation_effects,
        "admitted_job",
        AsyncMock(
            return_value=(
                owner,
                generation,
                {
                    "request_digest": admitted["request_digest"],
                    "controller_configuration_digest": resolved[
                        "controller_configuration_digest"
                    ],
                    "expected_pvc_uid": None,
                },
            )
        ),
    )
    monkeypatch.setattr(creation_effects, "admit", AsyncMock(return_value=admitted))
    retry, row, carrier, seen = await creation_effects.observed_creation(
        db, monkeypatch
    )
    await retry.settle_adopted(
        request_id=str(row["request_id"]), carrier=carrier, observations=seen
    )
    vm = await _vm(db, owner)
    assert vm["provision_generation"] == str(generation)
    assert vm["rootdisk_pvc_uid"] == seen["rootdisk"]["pvc"]["metadata"]["uid"]
    return vm


async def _begin_next_vm(db, owner):
    request, fresh = creation_preflight.candidate(owner)
    store = VMCreationPreflightStore(db)
    return store, await store.begin(
        job_id=str(owner), request=request, fresh_context=fresh
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "record",
    [
        {"rootdisk": None, "rootdisk_goes_with_vm": None},
        {"rootdisk": "kept"},
        {"rootdisk": "gone", "rootdisk_goes_with_vm": None},
        {"rootdisk": "gone", "rootdisk_goes_with_vm": str(uuid4())},
        {"rootdisk": "gone", "vm_uid": str(uuid4())},
        None,
    ],
    ids=["not said", "kept", "not noted", "another disk", "another vm", "not done"],
)
async def test_only_a_proven_loss_gives_a_new_disk(db, monkeypatch, tmp_path, record):
    monkeypatch.setenv("VM_CREATION_RETRY_ENABLED", "true")
    owner, _controller, dispatcher = await _lost(db, monkeypatch)
    await _ticks_until(_freed(db, owner), dispatcher)
    disk = (await _vm(db, owner))["rootdisk_pvc_uid"]
    if record is None:
        await _unchecked(
            db,
            "UPDATE vm_workspace_cleanup_admissions SET outcome='identity_superseded' "
            "WHERE owner_id=$1",
            owner,
        )
    else:
        await _set_vm(db, owner, **record)
    await _click_resume(db, tmp_path, owner)
    old = (await _context(db, owner))["last_vm"]

    try:
        _store, begun = await _begin_next_vm(db, owner)
    except VMCreationRetryConflict:
        pass
    else:
        assert begun["expected_pvc_uid"] == disk

    # Nor does the admission itself take "no disk" for an answer.
    job = await db.get_job(str(owner)) | {"context": {"last_vm": old}}
    async with db.acquire() as conn, conn.transaction():
        with pytest.raises(VMCreationRetryConflict):
            await VMCreationRetryStore(db)._own_predecessor(conn, job, None, {})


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
    await _was_admitted_before(db, owner, 60)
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
async def test_an_old_recovery_that_may_still_go_on_is_left_alone(db, monkeypatch):
    """During an update the older version may still be at it, for 15 minutes."""
    owner, controller, _guest, dispatcher = await _left_open(db, monkeypatch)
    await _was_admitted_before(db, owner, -50)

    await _for(300, dispatcher)

    assert await _open_admissions(db, owner) == [(OLD_RECOVERY, None)]
    await _was_admitted_before(db, owner, 10)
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
@pytest.mark.parametrize("cancelled", [False, True], ids=["waits", "cancelled"])
@pytest.mark.parametrize("says", ["silent", "stops"])
@pytest.mark.parametrize("disk", ["goes", "stays"])
async def test_a_person_can_delete_a_job_whose_old_recovery_is_open(
    db, monkeypatch, disk, says, cancelled
):
    """The page says that Delete gives the files up, so it has to end."""
    owner, controller, guest, dispatcher = await _left_open(db, monkeypatch, disk=disk)
    guest.says = says
    if disk == "goes":
        await _for(600, dispatcher)
        page = await _page(db, owner)
        assert page == vm_provisioning_cleanup.VM_CANNOT_BE_REPLACED
    assert await _open_admissions(db, owner) == [(OLD_RECOVERY, None)]
    if cancelled:
        assert await db.cancel_job(str(owner))

    waited = await _ticks_until(
        _person_deletes(db, monkeypatch, controller, owner), dispatcher
    )

    # A guest that stops needs one click. Of the other the stop must be proven.
    assert waited <= (0 if says == "stops" else 900)
    assert not controller.vm_present and not controller.disk_present
    assert await _open_admissions(db, owner) == []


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
