"""A VM Job that ends while its VM is stopped by a sleep, sleeps or wakes.

Its sleep is closed, its disk stays until somebody deletes the Job, and the Delete
goes through. On real PostgreSQL with the real Cancel, approval, Delete, sweeper,
creation service and reaper. The VM controller and the snapshot store are faked.
"""
# ruff: noqa: F811 -- imported pytest fixtures and their parameter names

from __future__ import annotations

import json
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import UUID, uuid4

import pytest
from fastapi import HTTPException

from orchestrator.services import thread_retirement
from orchestrator.services import vm_provisioner as vm_provisioner_module
from orchestrator.services.job_delete_check import vm_needs_an_update
from orchestrator.services.vm_creation_retry import VMCreationRetryService
from orchestrator.services.vm_idle_lifecycle import (
    DISK_GOES_WITH_VM,
    VMIdleLifecycleStore,
)
from orchestrator.services.vm_provisioner import STOP_WITHOUT_GUEST_SETTLE_S
from shared.workspace_contract import WORKSPACE_DISPATCH_AUTHORITY_CONTEXT_KEY
from shared.workspace_idle_policy import (
    IdleEpisode,
    RuntimeIdentity,
    episode_document,
)
from tests._vm_delete_audit import only_its_own_disk_went
from tests.test_job_end_saves_first_real_postgres import _unchecked
from tests.test_job_vm_final_save_real_postgres import (
    _all_admissions,
    _clicks,
    _controls,
    _start,
    _time_passes,
)
from tests.test_missing_vm_disk_of_a_sleep_real_postgres import _left
from tests.test_vm_idle_lifecycle_real_postgres import (
    profiled_idle_image_policy,  # noqa: F401
    seed_wait,
)
from tests.test_vm_idle_terminal_review_real_postgres import (
    _quiet_forge,
    controls_for,
)
from tests.test_vm_idle_wake_limit_real_postgres import (
    WakingJob,
    _base_db,  # noqa: F401
    _db_fixture,  # noqa: F401
    _schema_applied,  # noqa: F401
    db,  # noqa: F401
    pg_dsn,  # noqa: F401
    postgres_db_fixture,  # noqa: F401
    runtime_schema,  # noqa: F401
    time_passes as pause_is_over,
    whole_schema,  # noqa: F401
)
from tests.test_vm_job_retained_late_purge_real_postgres import _controller_scope
from tests.test_vm_lifecycle_cleanup_real_postgres import ControllerFake
from tests.test_vm_resource_job_runtime_real_postgres import (
    charged_final_review,
    charged_idle_wait,
    charged_pinned_idle_wait,
)

STATES = pytest.mark.parametrize(
    "state",
    ["releasing", "asleep", "waking_no_vm", "waking_vm_not_ready", "waking_vm_ready"],
)
COMMANDS = pytest.mark.parametrize(
    "commands", [True, False], ids=["commands_on", "commands_off"]
)


class StoppedAgent:
    """The agent of a pinned Job: its Pod has ended, and goes when it may."""

    is_available = True

    def __init__(self):
        self.gone = False

    async def observe_agent_pod_exact(self, *_args, **_kwargs):
        if self.gone:
            return "exact_absent", None
        ended = SimpleNamespace(terminated=SimpleNamespace(exit_code=0))
        return "exact_terminal", SimpleNamespace(
            spec=SimpleNamespace(containers=[SimpleNamespace(name="agent")]),
            status=SimpleNamespace(
                container_statuses=[SimpleNamespace(name="agent", state=ended)]
            ),
        )

    async def release_agent_pod_finalizer_exact(self, *_args, **_kwargs):
        self.gone = True
        return True


class EndingJob(WakingJob):
    """A charged Job, and one controller that answers for the VM it has now."""

    commands = True
    charged = True

    def __init__(self, db, monkeypatch, policy, retry, operation, identity):
        self.controller = ControllerFake(identity)
        self.controller.vmi_uid = identity["vmi_uid"]
        self.controller.attest_vm_cleanup_stop = self._proof
        self.controller.attest_workspace_runtime = self._attest
        self.controller._query_http = self._asked
        self.agent = StoppedAgent()
        super().__init__(db, monkeypatch, policy, retry, operation, identity)

    def restart(self):
        from orchestrator.application import workspace as composition

        self.monkeypatch.setattr(
            composition.vm_provisioner_module, "vm_provisioner", self.controller
        )
        self.monkeypatch.setattr(
            composition.agent_provisioner_module, "agent_provisioner", self.agent
        )
        self.monkeypatch.setattr(
            composition.controls_composition,
            "thread_retirement_operations",
            lambda _: None,
        )
        _manager, self.reaper, self.store = _start(
            self.db, self.controller, commands=self.commands
        )
        self.controls = _controls(self.db, self.controller)
        self.controls.dependencies.snapshot_service = self.store
        for name in (
            "handle_scholar_completion",
            "maybe_wake_session",
            "prepare_pinned_mutation_target",
        ):
            setattr(self.controls.dependencies, name, AsyncMock(return_value=None))
        for name in ("kick_session_wake_drain", "trigger_dispatch"):
            setattr(self.controls.dependencies, name, lambda: None)
        self.controls.dependencies.manifest_cancel = AsyncMock(return_value=False)
        self.controls.dependencies.completion_commands_enabled = lambda: self.commands
        self.controls.dependencies.completion_control = SimpleNamespace(
            dispatch_guard_kwargs=lambda: {
                "completion_commands_enabled": self.commands
            },
            active_claim=lambda _job: False,
        )
        self.service = composition.vm_idle_service(SimpleNamespace(postgres_db=self.db))
        return self.service

    async def _proof(self, candidate):
        """The controller's own look. For a disk that goes later it says where."""
        plain = type(self.controller).attest_vm_cleanup_stop
        proof = await plain(self.controller, candidate)
        if proof is None or "controller_scope" not in candidate:
            return proof
        request_id = await self.db.fetchval(
            "SELECT request_id FROM vm_creation_retries WHERE provision_generation=$1",
            UUID(candidate["provision_generation"]),
        )
        return {
            **proof,
            "controller_scope": await _controller_scope(self.db, request_id),
        }

    async def _asked(self, job_id, *args, provision_generation=None, **options):
        """With the VM of the wake gone, somebody asks for the one that slept."""
        controller = self.controller
        if provision_generation != controller.identity["generation"]:
            assert provision_generation == self.identity["generation"]
            assert not controller.vm_present
            controller.identity = self.identity
        return await type(controller)._query_http(
            controller,
            job_id,
            *args,
            provision_generation=provision_generation,
            **options,
        )

    async def make_vm(self, **options):
        """From here on the controller knows the VM of the wake."""
        vm = await super().make_vm(**options)
        self.controller.identity = {**self.identity, **vm}
        self.controller.vmi_uid = vm["vmi_uid"]
        self.controller.vm_present = True
        self.controller.running = False
        return vm

    async def ready(self):
        self.controller.running = True
        self.monkeypatch.setattr(
            vm_provisioner_module,
            "retire_managed_repository_processes",
            AsyncMock(return_value=True),
        )
        return await super().ready()

    async def has_worked(self):
        """An agent had it. Without that nobody asks whether its files are saved."""
        await self.db.execute(
            "UPDATE jobs SET context=jsonb_set(context,ARRAY[$2::text],"
            '\'{"agent_id":"it"}\'::jsonb) WHERE id=$1',
            UUID(self.owner),
            WORKSPACE_DISPATCH_AUTHORITY_CONTEXT_KEY,
        )

    async def falls_asleep(self):
        for _ in range(6):
            await self.tick()
            if (await self.operation())["phase"] == "suspended":
                return
            await self.guest_time_passes()
        raise AssertionError(dict(await self.operation()))

    async def guest_time_passes(self):
        vm = (await self.context()).get("vm") or {}
        if vm.get("stop_without_guest"):
            await _time_passes(self.db, UUID(self.owner), STOP_WITHOUT_GUEST_SETTLE_S)
        if vm.get("retirement_retry_after"):
            await self.db.execute(
                "UPDATE jobs SET context=jsonb_set(context,"
                "'{vm,retirement_retry_after}','1'::jsonb) WHERE id=$1",
                UUID(self.owner),
            )

    async def goes_on(self, passes=6):
        """Everything that looks at this Job by itself, that many times."""
        for _ in range(passes):
            await self.tick()
            await VMCreationRetryService(self.db, self.controller).reconcile_once()
            await self.controls.reconcile_terminal_vm_cleanups(limit=50)
            await self.reaper.tick()
            await self.guest_time_passes()

    async def tick(self):
        await pause_is_over(self.db, self.id)
        return await self.service.reconcile_once()

    async def ends(self, how, tmp_path, *, takes_its_disk=False):
        job = await self.db.get_job(self.owner)
        if how == "cancel":
            return await self.controls.cancel(self.owner, job=job)
        controls = await controls_for(
            self.db,
            self.monkeypatch,
            tmp_path,
            commands=self.commands,
            takes_its_disk=takes_its_disk,
        )
        _quiet_forge(controls, self.monkeypatch)
        self.monkeypatch.setattr(
            type(controls), "publish_terminal_review", AsyncMock(), raising=True
        )
        return await controls.approve_job(
            self.owner, user={"id": "reviewer"}, job=job, request=None
        )

    async def click(self):
        """What a person gets who deletes the Job."""
        return await _clicks(
            self.db,
            self.monkeypatch,
            self.controller,
            UUID(self.owner),
            charged=self.charged,
        )()

    async def store_text(self, text):
        """What a Resume with a text does while the VM sleeps, stops or wakes."""
        return await VMIdleLifecycleStore(self.db).request_wake(
            self.owner,
            execution_requested=True,
            context_merge={"queued_feedback": text},
        )

    async def comes_back_for_a_review(self):
        """The agent has the text and worked on it. Its next result waits."""
        owner, vm = UUID(self.owner), (await self.context())["vm"]
        episode = IdleEpisode(
            str(uuid4()),
            1
            + await self.db.fetchval(
                "SELECT workspace_idle_revision FROM jobs WHERE id=$1", owner
            ),
            "human_review",
            str(uuid4()),
            datetime.now(timezone.utc),
            None,
            0,
            RuntimeIdentity(
                "job", self.owner, "vm", vm["provision_generation"], vm["vm_uid"]
            ),
        )
        await _unchecked(
            self.db, "UPDATE run_queue SET state='done' WHERE unit_id=$1", owner
        )
        await _unchecked(
            self.db,
            "UPDATE jobs SET status='pending_review',context=context-'queued_feedback',"
            "freeze_data=$2::jsonb,workspace_idle_revision=$3,"
            "workspace_idle_episode=$4::jsonb WHERE id=$1",
            owner,
            json.dumps({"freeze_type": "job_complete", "summary": "with a comma"}),
            episode.revision,
            json.dumps(episode_document(episode)),
        )

    async def status(self):
        return await self.db.fetchval(
            "SELECT status::text FROM jobs WHERE id=$1", UUID(self.owner)
        )

    async def opened(self, *, minutes, kind="ide", claimant=None):
        """Somebody has the VM open, or had it when the lease ran out."""
        vm = (await self.context())["vm"]
        return await self.db.fetchval(
            "INSERT INTO vm_idle_access_leases(owner_kind,owner_id,"
            "provision_generation,vm_uid,kind,claimed_by,acquired_at,expires_at,"
            "max_expires_at) VALUES('job',$1,$2::text::uuid,$3::text::uuid,$4,$5,"
            "now()-interval '2 hours',now()+make_interval(mins=>$6),"
            "now()+interval '1 day') RETURNING id",
            UUID(self.owner),
            vm["provision_generation"],
            vm["vm_uid"],
            kind,
            claimant or f"{uuid4()}:{uuid4()}",
            minutes,
        )

    async def open_things(self):
        """What must be over when the end of the Job is through."""
        owner = UUID(self.owner)
        return {
            "sleep": await self.db.fetchval(
                "SELECT phase FROM vm_idle_operations WHERE owner_id=$1 "
                "AND closed_at IS NULL",
                owner,
            ),
            "clean-up": await self.db.fetchval(
                "SELECT source FROM vm_workspace_cleanup_admissions "
                "WHERE owner_id=$1 AND completed_at IS NULL LIMIT 1",
                owner,
            ),
            "charge": await self.db.fetchval(
                "SELECT state FROM vm_resource_reservations WHERE state<>'released' "
                "LIMIT 1"
            ),
            "waits": await self.db.fetchval(
                "SELECT state FROM vm_resource_waiters "
                "WHERE state IN ('waiting','nonfit','parked') LIMIT 1"
            ),
            "marks": [
                key
                for key in await self.context()
                if key
                in ("_job_terminal_vm_cleanup", "_stateless_cancel_cleanup_pending")
            ],
        }


#: Its VM is up again. Its Delete is that of any Job of the shared pool whose VM runs.
RUNS_AGAIN = (409, vm_needs_an_update().message)

NOTHING_OPEN = {
    "sleep": None,
    "clean-up": None,
    "charge": None,
    "waits": None,
    "marks": [],
}


async def job_while(
    db, monkeypatch, state, *, review=False, commands=True, pinned=False
):
    """A charged Job in this state of its sleep, on the shared pool or ``pinned``."""
    seed = charged_final_review if review else charged_idle_wait
    if pinned:
        assert not review
        seed = charged_pinned_idle_wait
    policy, retry, _admitted, episode, identity = await seed(db, monkeypatch)
    monkeypatch.setenv(
        "VM_RESOURCE_ADMISSION_CONFIG", json.dumps(policy.policy_document)
    )
    job = await _is_put_to_sleep(db, monkeypatch, policy, retry, episode, identity)
    job.commands = commands
    job.restart()
    if state == "releasing":
        return job
    await job.falls_asleep()
    if state == "asleep":
        return job
    wake = await job.service.store.request_wake(job.owner, execution_requested=False)
    assert wake is not None
    if state == "waking_no_vm":
        await job.ask_for_vm()
        return job
    await job.make_vm()
    if state == "waking_vm_ready":
        assert await job.ready()
    return job


async def _is_put_to_sleep(db, monkeypatch, policy, retry, episode, identity):
    monkeypatch.setenv("VM_CONTROLLER_URL", "http://controller.invalid")
    monkeypatch.setenv("VM_LIFECYCLE_HMAC_SECRET", "x" * 64)
    monkeypatch.setattr(
        vm_provisioner_module,
        "retire_managed_repository_processes",
        AsyncMock(return_value=False),
    )
    operation = await VMIdleLifecycleStore(db).admit_release(
        str(retry["job_id"]),
        episode_id=episode.episode_id,
        revision=episode.revision,
        identity=identity,
    )
    assert operation is not None
    return EndingJob(db, monkeypatch, policy, retry, operation, identity)


async def job_without_a_charge(db, monkeypatch, state):
    """The same where no quotas are set: its creation is recorded, and no charge. The
    VM of a Job from before ``creationRetryEnabled`` is never put to sleep."""
    for key, value in {
        "WORKSPACE_IDLE_RELEASE_ENABLED": "true",
        "VM_CREATION_RETRY_ENABLED": "true",
        "VM_REMOTE_OPERATION_PROTOCOL_ENABLED": "true",
        "VM_MODE": "same-cluster",
        "VM_PERSISTENT_ROOTDISK": "true",
    }.items():
        monkeypatch.setenv(key, value)
    owner, episode, identity = await seed_wait(db)
    async with db.acquire() as conn, conn.transaction():
        await conn.execute("SET LOCAL session_replication_role=replica")
        await conn.execute(
            "UPDATE vm_creation_retries SET controller_configuration="
            "'{\"version\":1}'::jsonb WHERE job_id=$1",
            owner,
        )
    job = await _is_put_to_sleep(
        db, monkeypatch, None, {"job_id": owner}, episode, identity
    )
    job.charged = False
    if state != "releasing":
        await job.falls_asleep()
    if state == "waking":
        assert await job.service.store.request_wake(
            job.owner, execution_requested=False
        )
    return job


# --- every end closes the sleep ----------------------------------------------


@pytest.mark.asyncio
@COMMANDS
@STATES
@pytest.mark.parametrize("end", ["cancel", "approve"])
async def test_every_end_leaves_no_open_operation(
    db, monkeypatch, tmp_path, end, state, commands
):
    job = await job_while(
        db, monkeypatch, state, review=end == "approve", commands=commands
    )
    await job.has_worked()

    answer = await job.ends(end, tmp_path)

    ended = "cancelled" if end == "cancel" else "completed"
    assert answer["status"] == ("cancelled" if end == "cancel" else "approved")
    assert await job.status() == ended
    await job.goes_on()
    assert await job.status() == ended
    if (end, state) == ("cancel", "waking_vm_ready"):
        # It runs until the Delete, as that of any Job that is cancelled at work.
        assert (await job.open_things())["sleep"] is None
        assert (await job.operation())["phase"] == "ready"
        assert job.controller.vm_present and job.controller.disk_present
        return
    assert await job.open_things() == NOTHING_OPEN
    vm = (await job.context())["vm"]
    assert vm["status"] == "deleted" and not job.controller.vm_present
    assert "_suspend_remote_io_closed" not in vm
    assert "idle_wake_operation_id" not in vm
    if state == "waking_vm_ready":
        # Its VM was up: the ordinary end saves its files and takes the disk.
        assert (await job.operation())["phase"] == "ready"
        assert job.store.saves and not job.controller.disk_present
        return
    assert (await job.operation())["phase"] == "superseded"
    assert (vm["rootdisk"], vm["rootdisk_pvc_uid"]) == ("kept", job.identity["pvc_uid"])
    assert job.controller.disk_present


@pytest.mark.asyncio
@STATES
@pytest.mark.parametrize("end", ["cancel", "delete"])
async def test_a_pinned_job_ends_in_every_state(db, monkeypatch, tmp_path, end, state):
    """Its agent goes before its VM, also when the Job has none any more."""
    job = await job_while(db, monkeypatch, state, pinned=True)

    if end == "cancel":
        assert (await job.ends("cancel", tmp_path))["status"] == "cancelled"
        await job.goes_on()
        open_things = await job.open_things()
        assert open_things["sleep"] is open_things["charge"] is None
    for _ in range(3):
        told = await job.click()
        if told[0] == "deleted":
            break
        assert told[0] == 503 and end == "delete", told
        await job.goes_on(passes=3)

    assert told == ("deleted", "")
    assert await db.get_job(job.owner) is None
    assert not job.controller.disk_present and not job.controller.vm_present
    await only_its_own_disk_went(db, UUID(job.owner), job.identity["pvc_uid"])


@pytest.mark.asyncio
@pytest.mark.parametrize("moment", ["first", "last"])
@pytest.mark.parametrize("ended", ["by_this_delete", "by_a_cancel"])
async def test_a_resume_while_a_job_that_slept_is_deleted_wins(
    db, monkeypatch, tmp_path, ended, moment
):
    """The Delete ends the sleep and the Job, and only then takes the kept disk.
    ``last``: when all that it goes by has been read."""
    job = await job_while(db, monkeypatch, "asleep", pinned=True)
    owner = UUID(job.owner)
    if ended == "by_a_cancel":
        assert (await job.ends("cancel", tmp_path))["status"] == "cancelled"
        await job.goes_on()
    on, name = (
        (thread_retirement, "_release_job_vm")
        if moment == "first"
        else (job.controller, "capture_vm_teardown_identity")
    )
    go_on, resumes = getattr(on, name), []

    async def after_a_resume(*args, **kwargs):
        if not resumes and await job.status() == "cancelled":
            text = {"queued_feedback": "one more page"}
            resumes.append(await db.queue_job_for_resume(job.owner, text))
        return await go_on(*args, **kwargs)

    with monkeypatch.context() as patched:
        patched.setattr(on, name, after_a_resume)
        before = await _all_admissions(db, owner)
        told = await job.click()

    assert resumes == [True] and told[0] == 409, told
    assert await job.status() == "paused"
    context = await job.context()
    assert context["queued_feedback"] == "one more page"
    assert context["vm"]["rootdisk"] == "kept" and job.controller.disk_present
    assert await _all_admissions(db, owner) == before

    # Nothing is left in the way of a Delete that a person asks for after it.
    for _ in range(3):
        told = await job.click()
        if told[0] == "deleted":
            break
        await job.goes_on(passes=3)
    assert told == ("deleted", "") and not job.controller.disk_present


@pytest.mark.asyncio
@pytest.mark.parametrize("end", ["cancel", "approve"])
async def test_an_end_while_asleep_closes_in_its_own_transaction(
    db, monkeypatch, tmp_path, end
):
    """Nobody has to look at the Job again for that."""
    job = await job_while(db, monkeypatch, "asleep", review=end == "approve")

    await job.ends(end, tmp_path)

    operation = await job.operation()
    assert operation["phase"] == "superseded" and operation["closed_at"] is not None
    assert operation["reason"] is None and operation["claimed_by"] is None
    vm = (await job.context())["vm"]
    assert (vm["status"], vm["rootdisk"]) == ("deleted", "kept")
    assert "_job_terminal_vm_cleanup" not in await job.context()


@pytest.mark.asyncio
async def test_cancel_closes_in_its_own_transaction(db, monkeypatch, tmp_path):
    """A Cancel that is rolled back leaves the sleep as it was."""
    job = await job_while(db, monkeypatch, "asleep")
    before = dict(await job.operation()), await job.context()
    close = VMIdleLifecycleStore.close_ended_job_on_conn

    async def killed(self, conn, job_id):
        assert await close(self, conn, job_id) == "closed"
        raise RuntimeError("killed")

    monkeypatch.setattr(VMIdleLifecycleStore, "close_ended_job_on_conn", killed)
    with pytest.raises(RuntimeError, match="killed"):
        await db.cancel_stateless_job(job.owner)

    assert (dict(await job.operation()), await job.context()) == before
    assert await job.status() == "waiting_for_reply"


@pytest.mark.asyncio
async def test_a_cancel_during_the_stop_is_finished_after_a_restart(
    db, monkeypatch, tmp_path
):
    job = await job_while(db, monkeypatch, "releasing")
    await job.tick()
    await job.ends("cancel", tmp_path)
    assert (await job.operation())["closed_at"] is None

    job.restart()
    await job.goes_on()

    assert await job.open_things() == NOTHING_OPEN
    assert (await job.operation())["phase"] == "superseded"
    assert job.controller.disk_present and not job.controller.vm_present


@pytest.mark.asyncio
@STATES
@pytest.mark.parametrize("status", ["completed", "failed"])
async def test_an_end_that_did_not_know_the_sleep_is_closed_too(
    db, monkeypatch, state, status
):
    """An older version ended it, or it failed. Nothing else will look at it."""
    job = await job_while(db, monkeypatch, state)
    await db.execute(
        "UPDATE jobs SET status=$2,freeze_data=NULL WHERE id=$1",
        UUID(job.owner),
        status,
    )

    await job.goes_on()

    assert (await job.operation())["closed_at"] is not None
    assert (await job.open_things())["charge"] is None or state == "waking_vm_ready"


@pytest.mark.asyncio
@pytest.mark.parametrize("status", ["cancelled", "failed"])
async def test_a_wake_that_still_asks_for_its_settings_is_given_up(
    db, monkeypatch, status
):
    """No creation is recorded yet. That of a failed Job could still be."""
    job = await job_while(db, monkeypatch, "asleep")
    assert await job.service.store.request_wake(job.owner, execution_requested=False)
    await job.tick()
    asked = (await job.context())["vm"]["creation_preflight"]
    assert asked["state"] == "queued" and await db.fetchval(
        "SELECT count(*)=1 FROM vm_creation_retries WHERE job_id=$1", UUID(job.owner)
    )
    await db.execute(
        "UPDATE jobs SET status=$2,freeze_data=NULL WHERE id=$1",
        UUID(job.owner),
        status,
    )

    await job.goes_on()

    assert (await job.operation())["phase"] == "superseded"
    vm = (await job.context())["vm"]
    assert (vm["status"], vm["rootdisk"]) == ("deleted", "kept")
    assert vm["vm_uid"] == job.identity["vm_uid"] and job.controller.disk_present
    # Whoever resolves it now gets nothing.
    assert "_vm_creation_pending" not in await job.context()
    assert await job.click() == ("deleted", "")
    await only_its_own_disk_went(db, UUID(job.owner), job.identity["pvc_uid"])


@pytest.mark.asyncio
@pytest.mark.parametrize("vm_status", ["ready", "failed"])
async def test_a_wake_that_a_connection_waited_for_ends_as_ready(
    db, monkeypatch, tmp_path, vm_status
):
    """Its VM was proven to be the next one. PostgreSQL lets such a sleep only end as
    ``ready``, also when that VM has failed since (guard_vm_idle_access_rebind)."""
    job = await job_while(db, monkeypatch, "waking_vm_ready")
    for _ in range(3):
        if (await job.operation())["access_rebind_proof"] is not None:
            break
        await job.tick()
    operation = await job.operation()
    assert operation["access_rebind_proof"] is not None
    assert operation["closed_at"] is None and operation["wake_ready_at"] is not None
    await db.execute(
        "UPDATE jobs SET context=jsonb_set(context,'{vm,status}',to_jsonb($2::text)) "
        "WHERE id=$1",
        UUID(job.owner),
        vm_status,
    )

    assert (await job.ends("cancel", tmp_path))["status"] == "cancelled"

    operation = await job.operation()
    assert (operation["phase"], operation["closed_at"] is None) == ("ready", False)
    assert "idle_wake_operation_id" not in (await job.context())["vm"]


@pytest.mark.asyncio
async def test_a_sleeping_job_does_not_stop_the_clean_up_of_old_agents(
    db, monkeypatch, tmp_path
):
    """It keeps the name of the agent that was stopped with its VM. All old agents go
    in one statement, so that one name kept every one of them."""
    job = await job_while(db, monkeypatch, "asleep", pinned=True)
    its_agent = await db.fetchval(
        "SELECT assigned_agent_id FROM jobs WHERE id=$1", UUID(job.owner)
    )
    assert its_agent == (await job.operation())["pinned_agent_id"]
    another = await db.fetchval(
        "INSERT INTO agents(config_name,hostname,status) "
        "VALUES('worker_base','an-old-agent','offline') RETURNING id"
    )
    await db.execute(
        "UPDATE agents SET status='offline',last_heartbeat=now()-interval '3 days' "
        "WHERE id=ANY($1::uuid[])",
        [its_agent, another],
    )

    assert await db.gc_offline_agents() == 1
    assert await db.fetchval("SELECT array_agg(id) FROM agents") == [its_agent]
    assert (await job.ends("cancel", tmp_path))["status"] == "cancelled"
    assert await db.gc_offline_agents() == 1


# --- the disk stays until the Delete -----------------------------------------


@pytest.mark.asyncio
@pytest.mark.parametrize("stored", [True, False], ids=["store", "no_store"])
@pytest.mark.parametrize("end", ["cancel", "approve"])
async def test_an_end_while_asleep_keeps_the_disk_until_delete(
    db, monkeypatch, tmp_path, end, stored
):
    job = await job_while(db, monkeypatch, "asleep", review=end == "approve")
    job.store.is_available = stored
    await job.ends(end, tmp_path)

    await job.goes_on(passes=8)
    assert job.controller.disk_present
    assert (await job.context())["vm"]["rootdisk"] == "kept"

    assert await job.click() == ("deleted", "")
    assert not job.controller.disk_present
    assert await db.get_job(job.owner) is None
    await only_its_own_disk_went(db, UUID(job.owner), job.identity["pvc_uid"])


@pytest.mark.asyncio
@COMMANDS
@STATES
async def test_delete_in_every_state(db, monkeypatch, state, commands):
    job = await job_while(db, monkeypatch, state, commands=commands)

    told = await job.click()
    if state == "waking_vm_ready":
        assert told == RUNS_AGAIN
        assert await job.status() == "waiting_for_reply"
        assert job.controller.disk_present and job.controller.vm_present
        return
    for _ in range(3):
        if told[0] == "deleted":
            break
        # It says that it waits, and the background brings that to an end.
        assert told[0] == 503, told
        assert (await job.db.get_job(job.owner)) is not None
        await job.goes_on(passes=3)
        told = await job.click()

    assert told == ("deleted", "")
    assert await db.get_job(job.owner) is None
    assert not job.controller.disk_present and not job.controller.vm_present
    assert all(
        outcome for _source, outcome in await _all_admissions(db, UUID(job.owner))
    )
    assert not await db.fetchval(
        "SELECT EXISTS(SELECT 1 FROM vm_resource_reservations WHERE state<>'released')"
    )
    if state == "asleep":
        assert (await job.operation())["phase"] == "superseded"
    await only_its_own_disk_went(db, UUID(job.owner), job.identity["pvc_uid"])


@pytest.mark.asyncio
@pytest.mark.parametrize("end", ["cancel", "approve"])
@STATES
async def test_delete_after_an_end_in_every_state(
    db, monkeypatch, tmp_path, end, state
):
    job = await job_while(db, monkeypatch, state, review=end == "approve")
    await job.ends(end, tmp_path)
    await job.goes_on()

    if (end, state) == ("cancel", "waking_vm_ready"):
        assert await job.click() == RUNS_AGAIN and job.controller.disk_present
        return
    assert await job.click() == ("deleted", "")
    assert not job.controller.disk_present and not job.controller.vm_present
    await only_its_own_disk_went(db, UUID(job.owner), job.identity["pvc_uid"])


@pytest.mark.asyncio
@pytest.mark.parametrize("end", ["cancel", "approve", "delete"])
async def test_a_job_whose_disk_is_missing_ends_and_is_deleted(
    db, monkeypatch, tmp_path, end
):
    """Its wake is held for the disk. Nobody has to accept that first."""
    job = await job_while(db, monkeypatch, "asleep", review=end == "approve")
    assert await job.service.store.request_wake(job.owner, execution_requested=False)
    _left(monkeypatch, job.controller)
    job.controller.disk_present = False
    await job.tick()
    held = await job.operation()
    assert (held["phase"], held["reason"]) == ("wake_held", "volume_missing")

    if end != "delete":
        await job.ends(end, tmp_path)
        await job.goes_on()
        assert await job.open_things() == NOTHING_OPEN
    assert await job.click() == ("deleted", "")

    assert await db.get_job(job.owner) is None
    assert (await job.operation())["closed_at"] is not None


class Dies(BaseException):
    """The process ends here. Nothing catches it."""


@pytest.mark.asyncio
@pytest.mark.parametrize("ended", [False, True], ids=["waits", "cancelled"])
async def test_a_delete_that_died_after_its_purge_is_finished_by_the_next_one(
    db, monkeypatch, tmp_path, ended
):
    """The VM of its wake was given back, with a receipt. The Delete purged the disk
    and died before that was written down."""
    job = await job_while(db, monkeypatch, "waking_vm_not_ready")
    owner = UUID(job.owner)
    if ended:
        assert (await job.ends("cancel", tmp_path))["status"] == "cancelled"
        await job.goes_on()
    else:
        await db.execute(
            "UPDATE vm_idle_operations SET wake_attempt=4 WHERE id=$1", job.id
        )
        await job.made_ago(901)
        for _ in range(4):
            await job.tick()
            await job.guest_time_passes()
    assert await db.fetchval(
        "SELECT count(*)=1 FROM vm_resource_cleanup_stop_receipts "
        "WHERE stop_evidence->>'pvc_disposition'='retained'"
    ), dict(await job.operation())
    sent = job.controller._delete_http

    async def sent_and_dead(*args, purge_disk=True, **options):
        await sent(*args, purge_disk=purge_disk, **options)
        if purge_disk:
            raise Dies

    job.controller._delete_http = sent_and_dead
    with pytest.raises(Dies):
        for _ in range(3):
            await job.click()
            await job.goes_on(passes=3)
    assert not job.controller.disk_present
    [left] = [
        source for source, outcome in await _all_admissions(db, owner) if not outcome
    ]
    assert left == "public_vm_delete"

    # Without its disk it may not go on, whoever asks.
    assert await job.status() == "cancelled"
    assert await db.ended_job_vm_cleanup_open(job.owner)
    assert not await db.queue_job_for_resume(
        job.owner, {"queued_feedback": "go on"}, expected_status="cancelled"
    )
    assert not await db.queue_stateless_job_for_resume(
        job.owner, expected_status="cancelled"
    )

    job.controller._delete_http = sent
    job.restart()
    assert await job.click() == ("deleted", "")
    assert await db.get_job(job.owner) is None
    await only_its_own_disk_went(db, owner, job.identity["pvc_uid"])


@pytest.mark.asyncio
async def test_a_delete_waits_until_the_approval_is_written_down(
    db, monkeypatch, tmp_path, caplog
):
    """The approval of a Job that sleeps is written into its repository later. The
    Delete takes the note about that with it, so it waits, but not for good."""
    job = await job_while(db, monkeypatch, "asleep", review=True)
    assert (await job.ends("approve", tmp_path))["status"] == "approved"
    await _unchecked(
        db,
        "UPDATE vm_idle_operations SET terminal_published_at=NULL WHERE id=$1",
        job.id,
    )

    status, message = await job.click()
    assert status == 503 and "its approval is still being written" in message
    assert job.controller.disk_present and await db.get_job(job.owner) is not None

    await _unchecked(
        db,
        "UPDATE vm_idle_operations SET terminal_decided_at=now()-interval '11 minutes' "
        "WHERE id=$1",
        job.id,
    )
    caplog.clear()
    assert await job.click() == ("deleted", "")
    # What is dropped with it can be found.
    lines = [r.getMessage() for r in caplog.records if r.levelname == "WARNING"]
    assert any(job.owner in line and "approval" in line for line in lines)


@pytest.mark.asyncio
async def test_a_record_that_names_another_vm_is_left_and_said(
    db, monkeypatch, tmp_path, caplog
):
    """Nothing makes such a record. If there is one, its disk can be found."""
    job = await job_while(db, monkeypatch, "asleep")
    other = str(uuid4())
    await _unchecked(
        db,
        "UPDATE jobs SET context=jsonb_set(context,'{vm,vm_uid}',to_jsonb($2::text)) "
        "WHERE id=$1",
        UUID(job.owner),
        other,
    )

    assert (await job.ends("cancel", tmp_path))["status"] == "cancelled"

    assert (await job.operation())["phase"] == "superseded"
    assert (await job.context())["vm"]["vm_uid"] == other
    assert job.controller.disk_present
    lines = [r.getMessage() for r in caplog.records if r.levelname == "WARNING"]
    assert any(job.identity["pvc_uid"] in line and other in line for line in lines)


@pytest.mark.asyncio
@pytest.mark.parametrize("state", ["releasing", "asleep", "waking"])
@pytest.mark.parametrize("end", ["cancel", "delete"])
async def test_a_job_without_a_charge_ends_and_is_deleted(
    db, monkeypatch, tmp_path, end, state
):
    job = await job_without_a_charge(db, monkeypatch, state)
    disk = job.identity["pvc_uid"]

    if end == "cancel":
        assert (await job.ends("cancel", tmp_path))["status"] == "cancelled"
        await job.goes_on()
        assert await job.open_things() == NOTHING_OPEN
        vm = (await job.context())["vm"]
        assert (vm["rootdisk"], vm["rootdisk_pvc_uid"]) == ("kept", disk)
        assert job.controller.disk_present and not job.controller.vm_present
    told = await job.click()
    if told[0] == 503 and end == "delete" and state == "releasing":
        assert job.controller.disk_present
        await job.goes_on()
        told = await job.click()

    assert told == ("deleted", "")
    assert await db.get_job(job.owner) is None
    assert not job.controller.disk_present and not job.controller.vm_present
    assert (await job.operation())["phase"] == "superseded"
    await only_its_own_disk_went(db, UUID(job.owner), disk)


@pytest.mark.asyncio
@pytest.mark.parametrize("ended", [False, True], ids=["waits", "ended"])
async def test_a_retained_resume_that_slept_loses_nothing(db, monkeypatch, ended):
    """It went on with the disk that its Cancel had kept. That one has a proof of its
    own, which does not know a sleep: the Delete would cancel the Job and never end."""
    job = await job_while(db, monkeypatch, "asleep")
    owner = UUID(job.owner)
    async with db.acquire() as conn, conn.transaction():
        await conn.execute("SET LOCAL session_replication_role=replica")
        await conn.execute(
            "UPDATE jobs SET context=jsonb_set(context,"
            "'{_vm_job_retained_resume}',to_jsonb($2::text)) WHERE id=$1",
            owner,
            str(uuid4()),
        )
    if ended:
        await db.execute(
            "UPDATE jobs SET status='failed',freeze_data=NULL WHERE id=$1", owner
        )
        await job.goes_on(passes=2)
    before = dict(await db.fetchrow("SELECT * FROM jobs WHERE id=$1", owner))
    sleep = dict(await job.operation())

    refused = vm_needs_an_update()
    for _ in range(2):
        assert await job.click() == (refused.status, refused.message)

    assert dict(await db.fetchrow("SELECT * FROM jobs WHERE id=$1", owner)) == before
    assert dict(await job.operation()) == sleep
    assert job.controller.disk_present


# --- a wake whose VM never ran on a machine ----------------------------------


@pytest.mark.asyncio
@pytest.mark.parametrize("end", ["cancel", "approve", "delete"])
async def test_a_wake_whose_vm_never_got_a_machine_gives_its_charge_back(
    db, monkeypatch, tmp_path, end
):
    """Nobody has seen its launcher run, so its charge is still a reservation."""
    job = await job_while(db, monkeypatch, "asleep", review=end == "approve")
    assert await job.service.store.request_wake(job.owner, execution_requested=False)
    vm = await job.make_vm(bound=False)
    job.controller.unscheduled = True
    job.controller.ran_before = False

    if end == "delete":
        assert (await job.click())[0] == 503
    else:
        await job.ends(end, tmp_path)
    await job.goes_on()

    charge = await db.fetchrow(
        "SELECT state,vm_uid,release_evidence FROM vm_resource_reservations WHERE id=$1",
        vm["reservation"],
    )
    assert charge["state"] == "released"
    assert (
        json.loads(charge["release_evidence"])["kind"] == "exact_cleanup_unbound_absent"
    )
    assert (await job.operation())["closed_at"] is not None
    assert await job.click() == ("deleted", "")
    assert not job.controller.disk_present


# --- a release that waits because the disk goes with its VM ------------------


@pytest.mark.asyncio
@pytest.mark.parametrize("end", ["cancel", "delete"])
async def test_a_release_held_for_its_disk_leaves_the_hold_at_every_end(
    db, monkeypatch, tmp_path, end
):
    job = await job_while(db, monkeypatch, "releasing")
    job.controller.owns_disk = True
    await job.tick()
    held = await job.operation()
    assert (held["phase"], held["reason"]) == ("release_held", DISK_GOES_WITH_VM)

    if end == "delete":
        assert (await job.click())[0] == 503
    else:
        await job.ends("cancel", tmp_path)
    await job.goes_on()

    operation = await job.operation()
    assert (operation["phase"], operation["reason"]) == (
        "superseded",
        DISK_GOES_WITH_VM,
    )
    # The VM is up as before. A Cancel cannot keep the disk of this one, so it runs on.
    assert (await job.context())["vm"]["status"] == "ready"
    assert await job.click() == RUNS_AGAIN
    assert job.controller.vm_present and job.controller.disk_present


@pytest.mark.asyncio
async def test_a_release_that_goes_on_forgets_why_it_was_held(
    db, monkeypatch, tmp_path
):
    """The disk was made independent of the VM meanwhile."""
    job = await job_while(db, monkeypatch, "releasing")
    job.controller.owns_disk = True
    await job.tick()
    job.controller.owns_disk = False
    await job.ends("cancel", tmp_path)

    await job.goes_on()

    operation = await job.operation()
    assert (operation["phase"], operation["reason"]) == ("superseded", None)
    assert job.controller.disk_present


# --- open connections --------------------------------------------------------


@pytest.mark.asyncio
@pytest.mark.parametrize("kind", ["ide", "ssh"])
async def test_cancel_closes_open_connections(db, monkeypatch, tmp_path, kind):
    job = await job_while(db, monkeypatch, "waking_vm_ready")
    claimant = f"{uuid4()}:{uuid4()}"
    lease = await job.opened(minutes=5, kind=kind, claimant=claimant)

    assert (await job.ends("cancel", tmp_path))["status"] == "cancelled"

    assert await db.fetchval(
        "SELECT closed_at IS NOT NULL FROM vm_idle_access_leases WHERE id=$1", lease
    )
    assert not await job.service.store.renew_access(
        job.owner, kind=kind, claimant=claimant
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(("minutes", "closes"), [(-1, True), (5, False)])
async def test_an_operation_that_ran_out_does_not_hold_the_delete(
    db, monkeypatch, minutes, closes
):
    """An IDE that was being opened when its orchestrator was killed."""
    job = await job_while(db, monkeypatch, "asleep")
    lease = await job.opened(
        minutes=minutes, claimant=f"{uuid4()}:operation:{uuid4()}:{uuid4()}"
    )

    told = await job.click()

    if closes:
        assert told == ("deleted", "")
        return
    assert told[0] in (409, 503) and job.controller.disk_present
    assert not await db.fetchval(
        "SELECT closed_at IS NOT NULL FROM vm_idle_access_leases WHERE id=$1", lease
    )
    assert await job.status() == "waiting_for_reply"


# --- approval after somebody sent the Job back to work -----------------------


@pytest.mark.asyncio
@pytest.mark.parametrize("state", ["releasing", "asleep", "waking_vm_not_ready"])
@COMMANDS
async def test_an_approval_does_not_drop_a_text_that_the_vm_wakes_for(
    db, monkeypatch, tmp_path, state, commands
):
    job = await job_while(db, monkeypatch, state, review=True, commands=commands)
    assert await job.store_text("Use a comma.")
    before = await job.operation()

    with pytest.raises(HTTPException) as refused:
        await job.ends("approve", tmp_path)

    assert refused.value.status_code == 409
    assert "sent back to work" in refused.value.detail
    assert await job.status() == "pending_review"
    assert await job.operation() == before and before["wake_requested"]
    context = await job.context()
    assert context["queued_feedback"] == "Use a comma."
    assert "_completion_control_claim" not in context


@pytest.mark.asyncio
async def test_after_the_text_is_worked_on_a_later_final_approval_goes_through(
    db, monkeypatch, tmp_path
):
    job = await job_while(db, monkeypatch, "asleep", review=True)
    assert await job.store_text("Use a comma.")
    with pytest.raises(HTTPException):
        await job.ends("approve", tmp_path)

    # What the refusal promised: it goes on with the text and stops again.
    await job.wake_up()
    assert await job.status() == "paused"
    assert (await job.context())["queued_feedback"] == "Use a comma."
    await job.comes_back_for_a_review()

    answer = await job.ends("approve", tmp_path, takes_its_disk=True)
    assert (answer["status"], answer["summary"]) == ("approved", "with a comma")
    assert await job.status() == "completed"


@pytest.mark.asyncio
@COMMANDS
async def test_an_approval_after_a_wake_that_was_given_up(
    db, monkeypatch, tmp_path, commands
):
    """The wish to run waits for the next wake. That does not hold the approval,
    also when it came with a text: that VM may never start."""
    job = await job_while(db, monkeypatch, "asleep", review=True, commands=commands)
    await db.execute(
        "UPDATE vm_idle_operations SET wake_execution_requested=TRUE,"
        "wake_attempt=5,reason='start_failed' WHERE id=$1",
        job.id,
    )
    await db.merge_job_context(job.owner, {"queued_feedback": "Use a comma."})

    assert (await job.ends("approve", tmp_path))["status"] == "approved"

    operation = await job.operation()
    assert (operation["phase"], operation["reason"]) == ("superseded", None)
    assert await job.click() == ("deleted", "")
