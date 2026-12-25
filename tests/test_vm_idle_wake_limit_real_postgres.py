"""A VM wake has a deadline and a limit, and every held step says why."""

import ast
import json
import logging
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import UUID, uuid4

import pytest

from orchestrator.services import vm_idle_lifecycle as lifecycle
from orchestrator.services.agent_thread_status import update_thread_status
from orchestrator.services.dispatch_guards import vm_provisioning_decision
from orchestrator.services.message_route_reconciler import (
    reconcile_message_routes_once,
)
from orchestrator.services.vm_creation_dispatch import handle_creation_pending
from orchestrator.services.vm_creation_preflight import VMCreationPreflightStore
from orchestrator.services.vm_creation_retry_store import (
    VMCreationRetryConflict,
    VMCreationRetryStore,
)
from orchestrator.services.vm_idle_lifecycle import (
    VMIdleLifecycleService,
    VMIdleLifecycleStore,
)
from orchestrator.services.vm_idle_public import read_vm_idle_states
from orchestrator.services.vm_provisioner import VMProvisioner, VMTeardownResult
from orchestrator.services.vm_provisioning_cleanup import handle_provisioning_wait
from shared.vm_creation_issuance import canonical_configuration_digest
from shared.vm_creation_retry import canonical_request_digest
from tests.test_vm_idle_admission_handoff_real_postgres import (
    application_service,
    db as _runtime_db,
    runtime_schema,  # noqa: F401
    _db_fixture,  # noqa: F401
    whole_schema,  # noqa: F401
    _base_db,  # noqa: F401
    _schema_applied,  # noqa: F401
    postgres_db_fixture,  # noqa: F401
    pg_dsn,  # noqa: F401
    resolve_wake,
    suspended_charged_job,
)
from tests.test_vm_idle_pinned_session_real_postgres import (
    db as session_db,  # noqa: F401
    ready_pinned_thread,
    session_schema,  # noqa: F401
)
from tests.test_vm_idle_terminal_review_real_postgres import controls_for
from tests.test_vm_resource_configuration import whole_launcher_configuration
from tests.test_vm_resource_job_runtime_real_postgres import (
    charged_idle_wait,
    charged_pinned_idle_wait,
)

# controls_for loads the application, which sets up logging and reads the
# environment: both only once, before a test changes either.
import tests.test_job_control_operations  # noqa: E402,F401

db = _runtime_db
LIFECYCLE = "orchestrator.services.vm_idle_lifecycle"
ANSWER = "Use a comma."


def held(caplog, owner, *, level=None):
    """The reasons logged for one owner, oldest first."""
    return [
        record.getMessage().rsplit(": ", 1)[1]
        for record in caplog.records
        if record.name == LIFECYCLE
        and " held for " in record.getMessage()
        and str(owner) in record.getMessage()
        and level in (None, record.levelno)
    ]


async def time_passes(db, operation_id):
    """The pause of the last pass is over; its length stays readable."""
    await db.execute(
        "UPDATE vm_idle_operations SET retry_after=retry_after-late,"
        "last_progress_at=last_progress_at-late FROM "
        "(SELECT id AS op,retry_after-clock_timestamp()+interval '1 second' AS late "
        "FROM vm_idle_operations WHERE id=$1) p "
        "WHERE id=p.op AND retry_after>clock_timestamp()",
        operation_id,
    )


class WakingJob:
    """A charged Job whose VM sleeps, and the cluster its wakes run on."""

    def __init__(self, db, monkeypatch, policy, retry, operation, identity):
        self.db, self.monkeypatch, self.policy = db, monkeypatch, policy
        self.owner = str(retry["job_id"])
        self.id = operation["id"]
        self.identity = identity
        self.deletes = []
        self.made = []
        self.before_delete = None
        self.dispositions = []
        self.service = self.restart()

    def restart(self):
        """A new process: nothing is known but the database."""
        self.service = application_service(self.db, self.monkeypatch)
        provisioner = self.service.provisioner
        provisioner.release_vm_captured = self._delete
        provisioner.attest_vm_cleanup_stop = self._gone
        provisioner.attest_workspace_runtime = self._attest
        return self.service

    async def _delete(self, job_id, identity, **kwargs):
        self.deletes.append((identity.provision_generation, kwargs))
        if self.dispositions:
            return VMTeardownResult(self.dispositions.pop(0), False)
        await self.db.execute(
            "INSERT INTO managed_repository_process_zero_receipts "
            "(owner_kind,owner_id,scope,provisioner,runtime_incarnation) "
            "VALUES('job',$1,'vm','vm',$2) ON CONFLICT DO NOTHING",
            UUID(job_id),
            identity.provision_generation,
        )
        return VMTeardownResult("completed", True)

    async def _gone(self, _candidate):
        vm = self.made[-1]
        return {
            "version": 1,
            "kind": "vm_cleanup_physical_stop",
            "job_id": self.owner,
            "provision_generation": vm["generation"],
            "vm_uid": vm["vm_uid"],
            "vmi_uid": vm["vmi_uid"],
            "launcher_uid": vm["launcher_uid"],
            "pvc_uid": self.identity["pvc_uid"],
            "vm_absent": True,
            "vmi_absent": True,
            "launcher_absent": True,
            "same_generation_replacement": False,
            "pvc_disposition": "retained",
            "controller_authenticated": True,
        }

    async def _attest(self, _owner, **_kwargs):
        vm = (await self.context())["vm"]
        return SimpleNamespace(
            workspace_generation=vm["provision_generation"],
            vm_uid=vm["vm_uid"],
            vmi_uid=vm["vmi_uid"],
            launcher_pod_uid=vm["active_pod_uid"],
            rootdisk_pvc_uid=vm["rootdisk_pvc_uid"],
        )

    async def operation(self):
        return await self.service.store.get_operation(str(self.id))

    async def context(self):
        return json.loads(
            await self.db.fetchval(
                "SELECT context FROM jobs WHERE id=$1", UUID(self.owner)
            )
        )

    async def public(self):
        return (
            await read_vm_idle_states(self.db, owner_kind="job", owner_ids=[self.owner])
        )[self.owner]

    async def tick(self):
        """One pass of the sweeper after the pause of the last one."""
        await time_passes(self.db, self.id)
        return await self.service.reconcile_once()

    async def ask_for_vm(self):
        """The wake's creation request is resolved and waits for a machine."""
        assert await self.tick() == 1
        return await resolve_wake(
            self.db,
            self.monkeypatch,
            self.policy,
            await self.operation(),
            self.identity,
        )

    async def grant(self, source, *, seconds_ago=0, bound=True):
        """A machine is found and the VM is made; its guest is not up yet.

        Not ``bound``: nobody has seen its launcher run on that machine.
        """
        admitted = await self.policy.admit(request_id=str(source["request_id"]))
        assert admitted["action"] == "admitted", admitted
        await self.db.execute(
            "UPDATE vm_creation_retries SET next_probe_at=clock_timestamp()"
            "-interval '1 second' WHERE request_id=$1",
            source["request_id"],
        )
        store = VMCreationRetryStore(self.db)
        claim = next(
            row
            for row in await store.claim_due(limit=10)
            if row["request_id"] == source["request_id"]
        )
        grant = await store.authorize_controller(
            request_id=str(source["request_id"]),
            claim_token=str(claim["claim_token"]),
            observed={
                "job_id": self.owner,
                "provision_generation": str(source["provision_generation"]),
                "request_digest": claim["request_digest"],
                "controller_configuration_digest": claim[
                    "controller_configuration_digest"
                ],
                "expected_pvc_uid": self.identity["pvc_uid"],
            },
        )
        assert grant["allowed"], grant
        vm = {
            "generation": str(source["provision_generation"]),
            **{key: str(uuid4()) for key in ("vm_uid", "vmi_uid", "launcher_uid")},
        }
        await self.db.execute(
            "UPDATE vm_creation_retries SET state='succeeded',revision=revision+1,"
            "reason='creation_adopted',observed_vm_uid=$2,observed_pvc_uid=$3,"
            "resolved_at=clock_timestamp()-$4::int*interval '1 second',"
            "claim_token=NULL,claim_expires_at=NULL WHERE request_id=$1",
            source["request_id"],
            UUID(vm["vm_uid"]),
            UUID(self.identity["pvc_uid"]),
            seconds_ago,
        )
        await self.db.execute(
            "UPDATE vm_workspace_cleanup_admissions SET outcome='adopted',"
            "completed_at=clock_timestamp() WHERE id=(SELECT creation_admission_id "
            "FROM vm_creation_retries WHERE request_id=$1)",
            source["request_id"],
        )
        vm["reservation"] = UUID(admitted["reservation_id"])
        if bound:
            await self.bind(vm)
        assert await self.db.merge_vm_context_if_provision_generation(
            self.owner,
            vm["generation"],
            {
                "status": "created",
                "vm_uid": vm["vm_uid"],
                "vmi_uid": vm["vmi_uid"],
                "rootdisk_pvc_uid": self.identity["pvc_uid"],
                "identity_authenticated": True,
                "identity_provision_generation": vm["generation"],
                "creation_request_id": str(source["request_id"]),
                "provision_attempts": 1,
            },
        )
        self.made.append(vm)
        return vm

    async def bind(self, vm):
        """The signed inventory shows the launcher of this VM running."""
        await self.db.execute(
            "UPDATE vm_resource_reservations SET state='active',vm_uid=$2,"
            "vmi_uid=$3,launcher_uid=$4 WHERE id=$1",
            vm["reservation"],
            *(UUID(vm[key]) for key in ("vm_uid", "vmi_uid", "launcher_uid")),
        )

    async def make_vm(self, *, seconds_ago=0, bound=True):
        return await self.grant(
            await self.ask_for_vm(), seconds_ago=seconds_ago, bound=bound
        )

    async def made_ago(self, seconds):
        await self.db.execute(
            "UPDATE vm_creation_retries SET "
            "resolved_at=clock_timestamp()-$2::int*interval '1 second' "
            "WHERE provision_generation=$1",
            UUID(self.made[-1]["generation"]),
            seconds,
        )

    async def ready(self):
        """The prober's last write, refused once the VM is being given back."""
        vm = self.made[-1]
        return await self.db.merge_vm_context_if_provision_generation(
            self.owner,
            vm["generation"],
            {
                "status": "ready",
                "provision_attempts": 0,
                "vmi_uid": vm["vmi_uid"],
                "active_pod_uid": vm["launcher_uid"],
                "ssh_host": "10.42.0.92",
                "ssh_port": 22,
                "ssh_ready_source": "provisioner_probe",
                "ssh_host_key_fingerprint": "SHA256:" + "A" * 43,
            },
        )

    async def answer(self, text, **options):
        return await self.service.store.request_wake(
            self.owner,
            execution_requested=True,
            context_merge={"queued_feedback": text},
            **options,
        )

    async def fail_five_starts(self):
        for attempt in range(1, 6):
            await self.make_vm(seconds_ago=901)
            assert await self.tick() == 1
            assert (await self.operation())["wake_attempt"] == attempt

    async def wake_up(self):
        """A start that succeeds, up to the closed operation."""
        await self.make_vm()
        assert await self.ready()
        await self.tick()
        await self.tick()
        assert (await self.operation())["phase"] == "ready"


async def waking_job(db, monkeypatch):
    policy, retry, operation, _, identity = await suspended_charged_job(db, monkeypatch)
    return WakingJob(db, monkeypatch, policy, retry, operation, identity)


@pytest.mark.asyncio
async def test_a_vm_that_never_gets_ready_is_given_back(db, monkeypatch, caplog):
    job = await waking_job(db, monkeypatch)
    first = await job.operation()
    await job.make_vm()
    await job.made_ago(890)
    await job.tick()
    young = await job.operation()
    assert job.deletes == [] and young["wake_attempt"] == 0
    assert young["phase"] == "waking"
    assert young["wake_generation"] == first["wake_generation"]

    await job.made_ago(901)
    assert await job.tick() == 1
    assert [generation for generation, _ in job.deletes] == [
        str(first["wake_generation"])
    ]
    again, context = await job.operation(), await job.context()
    assert (again["phase"], again["wake_attempt"]) == ("waking", 1)
    assert again["wake_requested"] and again["reason"] == "start_timed_out"
    assert again["wake_generation"] not in (None, first["wake_generation"])
    assert again["wake_request_id"] not in (None, first["wake_request_id"])
    # The people who wait for this wake keep waiting for it.
    assert again["wake_id"] == first["wake_id"]
    vm = context["vm"]
    assert vm["status"] == "suspended"
    assert vm["provision_generation"] == job.identity["generation"]
    assert vm["rootdisk_pvc_uid"] == job.identity["pvc_uid"]
    # Spent boot attempts would cut the five starts to three.
    assert vm["provision_attempts"] == 0
    assert vm["_suspend_remote_io_closed"] == str(job.id)
    assert "idle_wake_operation_id" not in vm
    assert "last_vm" not in context and "_vm_creation_pending" not in context
    assert (
        await db.fetchval(
            "SELECT count(*) FROM vm_resource_reservations WHERE state<>'released'"
        )
        == 0
    )
    assert await job.public() == {"state": "waking", "reason_code": "start_timed_out"}

    # The second start is a VM of its own on the same disk, and it is taken.
    await job.make_vm()
    assert job.made[-1]["generation"] == str(again["wake_generation"])
    assert (await job.context())["vm"]["rootdisk_pvc_uid"] == job.identity["pvc_uid"]
    await job.tick()
    assert await job.ready()
    await job.tick()
    await job.tick()
    assert (await job.operation())["phase"] == "ready" and len(job.deletes) == 1
    assert held(caplog, job.owner, level=logging.WARNING).count("start_timed_out") == 1


@pytest.mark.asyncio
async def test_a_given_back_vm_keeps_the_disk(db, monkeypatch):
    job = await waking_job(db, monkeypatch)
    # The outside stop takes several passes; that is still one start.
    job.dispositions = ["process_zero_unproven", "retry_pending"]
    await job.make_vm(seconds_ago=901)
    for calls in (1, 2):
        await job.tick()
        waiting = await job.operation()
        assert len(job.deletes) == calls
        assert (waiting["phase"], waiting["wake_attempt"]) == ("waking", 0)
        assert waiting["wake_requested"] is True
        assert (await job.public())["reason_code"] == "start_timed_out"
        # Its own pause is respected: another pass does not ask again.
        await job.tick()
        assert len(job.deletes) == calls
        await db.execute(
            "UPDATE jobs SET context=jsonb_set(context,'{vm,retirement_retry_after}',"
            "'1'::jsonb) WHERE id=$1",
            UUID(job.owner),
        )
        assert not await job.ready()
    assert await job.tick() == 1
    assert (await job.operation())["wake_attempt"] == 1
    assert len(job.deletes) == 3
    assert all(call["purge_disk"] is False for _, call in job.deletes)
    assert (await job.context())["vm"]["rootdisk"] == "kept"
    assert (
        await db.fetchval(
            "SELECT count(*) FROM vm_workspace_cleanup_admissions WHERE owner_id=$1 "
            "AND source='dispatcher_vm_recycle'",
            UUID(job.owner),
        )
        == 1
    )


@pytest.mark.asyncio
async def test_after_the_last_attempt_the_reply_is_still_there(
    db, monkeypatch, tmp_path, caplog
):
    controls = await controls_for(db, monkeypatch, tmp_path)
    job = await waking_job(db, monkeypatch)
    route = json.loads(
        await db.fetchval("SELECT freeze_data FROM jobs WHERE id=$1", UUID(job.owner))
    )["route_id"]
    await db.execute(
        "INSERT INTO job_message_routes"
        "(route_id,job_id,thread_id,state,blocking,user_delivery_at,total_deadline) "
        "VALUES($1,$2,'d78144','user_direct',true,now(),$3)",
        UUID(route),
        UUID(job.owner),
        datetime.now(timezone.utc) - timedelta(minutes=1),
    )
    assert await job.answer(ANSWER, expected_route_id=route)

    async def message_tick():
        await reconcile_message_routes_once(
            db, resume_job=controls.internal_resume_job, notifier=AsyncMock()
        )

    await job.fail_five_starts()
    asleep = await job.operation()
    assert (asleep["phase"], asleep["reason"]) == (
        "suspended",
        "workspace_start_failed",
    )
    assert asleep["wake_requested"] is False and asleep["wake_generation"] is None
    assert asleep["wake_execution_requested"] is True
    assert len(job.made) == len(job.deletes) == 5
    assert await job.public() == {
        "state": "wake_held",
        "reason_code": "workspace_start_failed",
    }
    # The answer waits; the timeout notice neither follows it nor starts a VM.
    for _ in range(3):
        await message_tick()
        assert await job.tick() == 0
    assert await job.operation() == asleep and len(job.made) == 5
    context = await job.context()
    assert context["queued_feedback"] == ANSWER
    assert context["vm"]["status"] == "suspended"
    warnings = held(caplog, job.owner, level=logging.WARNING)
    assert warnings.count("workspace_start_failed") == 1
    assert warnings.count("start_timed_out") == 1

    # The person's next answer starts again at the first attempt.
    woken = await job.answer("And no header.", expected_route_id=route)
    assert (woken["phase"], woken["wake_attempt"], woken["reason"]) == (
        "waking",
        0,
        None,
    )
    await message_tick()
    assert (await job.context())["queued_feedback"] == f"{ANSWER}\n\nAnd no header."
    before = await db.fetchval(
        "SELECT COALESCE(input_seq,0) FROM run_queue WHERE unit_id=$1", UUID(job.owner)
    )
    await job.wake_up()
    row = await db.fetchrow("SELECT status FROM jobs WHERE id=$1", UUID(job.owner))
    queue = await db.fetchrow(
        "SELECT state,input_seq FROM run_queue WHERE unit_id=$1", UUID(job.owner)
    )
    assert row["status"] == "paused"
    assert (queue["state"], queue["input_seq"]) == ("queued", before + 1)
    assert (await job.context())["queued_feedback"] == f"{ANSWER}\n\nAnd no header."
    assert len(job.made) == 6 and len(job.deletes) == 5


@pytest.mark.asyncio
async def test_a_resume_without_a_text_after_the_last_attempt_starts_again(
    db, monkeypatch
):
    job = await waking_job(db, monkeypatch)
    assert await job.answer(ANSWER)
    await job.fail_five_starts()
    # An opened IDE tab is a new wish too, and the stored answer goes with it.
    woken = await job.service.store.request_wake(job.owner, execution_requested=False)
    assert woken["wake_attempt"] == 0 and woken["wake_requested"]
    assert woken["wake_execution_requested"] is True
    await job.wake_up()
    assert (await job.context())["queued_feedback"] == ANSWER
    assert (
        await db.fetchval(
            "SELECT state FROM run_queue WHERE unit_id=$1", UUID(job.owner)
        )
        == "queued"
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("last", [False, True])
async def test_a_restart_after_the_vm_was_given_back(db, monkeypatch, last):
    job = await waking_job(db, monkeypatch)
    before = await job.operation()
    if last:
        await db.execute(
            "UPDATE vm_idle_operations SET wake_attempt=4 WHERE id=$1", job.id
        )
    await job.make_vm(seconds_ago=901)

    with monkeypatch.context() as dying:
        dying.setattr(
            VMIdleLifecycleStore,
            "return_to_sleep_on_conn",
            AsyncMock(side_effect=ConnectionError("the process is gone")),
        )
        assert await job.tick() == 0
    assert (await job.context())["vm"]["status"] == "deleted"
    assert (await job.operation())["wake_generation"] == before["wake_generation"]

    job.restart()
    assert await job.tick() == 1
    row, vm = await job.operation(), (await job.context())["vm"]
    assert len(job.deletes) == len(job.made) == 1
    assert vm["status"] == "suspended" and vm["rootdisk"] == "kept"
    assert row["wake_attempt"] == (5 if last else 1)
    assert row["phase"] == ("suspended" if last else "waking")
    assert row["wake_requested"] is not last
    assert (
        await db.fetchval(
            "SELECT count(*) FROM vm_creation_retries WHERE job_id=$1", UUID(job.owner)
        )
        == 2
    )


@pytest.mark.asyncio
async def test_waiting_for_a_machine_is_no_attempt(db, monkeypatch, caplog):
    caplog.set_level(logging.INFO, logger=LIFECYCLE)
    job = await waking_job(db, monkeypatch)
    source = await job.ask_for_vm()
    await db.execute(
        "UPDATE vm_creation_retries SET reason='resource_wait' WHERE request_id=$1",
        source["request_id"],
    )
    await db.execute(
        "UPDATE vm_idle_operations SET admitted_at=clock_timestamp()-interval '3 hours' "
        "WHERE id=$1",
        job.id,
    )
    for _ in range(3):
        await job.tick()
    waiting = await job.operation()
    assert (waiting["phase"], waiting["reason"], waiting["wake_attempt"]) == (
        "waking",
        "resource_reservation_unavailable",
        0,
    )
    assert waiting["wake_requested"] is True
    assert await job.public() == {
        "state": "waking",
        "reason_code": "resource_reservation_unavailable",
    }
    logged = held(caplog, job.owner, level=logging.INFO)
    assert logged.count("resource_reservation_unavailable") == 1
    assert held(caplog, job.owner, level=logging.WARNING) == []

    # The clock starts when the VM is made, not when the wake was asked for.
    await job.grant(source)
    progress = await job.service.store.wake_progress(await job.operation())
    assert progress.state == "starting"
    assert progress.vm_made_at == await db.fetchval(
        "SELECT resolved_at FROM vm_creation_retries WHERE request_id=$1",
        source["request_id"],
    )
    await job.made_ago(890)
    await job.tick()
    assert job.deletes == [] and (await job.operation())["wake_attempt"] == 0
    await job.made_ago(901)
    await job.tick()
    assert len(job.deletes) == 1 and (await job.operation())["wake_attempt"] == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("durable", [True, False])
async def test_a_wake_behind_the_shutdown_of_an_older_vm_lacks_no_machine(
    db, monkeypatch, durable
):
    job = await waking_job(db, monkeypatch)
    source = await job.ask_for_vm()
    if durable:
        await db.execute(
            "UPDATE vm_creation_retries SET reason='previous_vm_wait' "
            "WHERE request_id=$1",
            source["request_id"],
        )
    else:
        await db.execute(
            "UPDATE jobs SET context=jsonb_set(context,'{vm}',context->'vm' || "
            '\'{"status":"waiting_capacity","waits_for_vm":"agent-vm-x"}\') '
            "WHERE id=$1",
            UUID(job.owner),
        )
    for _ in range(2):
        await job.tick()
    waiting = await job.operation()
    assert (waiting["phase"], waiting["reason"], waiting["wake_attempt"]) == (
        "waking",
        "vm_start_pending",
        0,
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("moment", ["after_the_look", "at_the_mark"])
async def test_a_vm_ready_while_it_is_given_back(db, monkeypatch, moment):
    job = await waking_job(db, monkeypatch)
    await job.make_vm(seconds_ago=901)
    owner = job.service.store if moment == "after_the_look" else db
    name = (
        "wake_progress"
        if moment == "after_the_look"
        else "merge_vm_context_if_provision_generation"
    )
    step, got_ready = getattr(owner, name), []

    async def racing(*args, **kwargs):
        if moment == "after_the_look":
            result = await step(*args, **kwargs)
        if not got_ready:
            got_ready.append(True)
            assert await job.ready()
        if moment == "at_the_mark":
            assert "retirement_cleanup_pending" not in args[2] or kwargs
            result = await step(*args, **kwargs)
        return result

    with monkeypatch.context() as race:
        race.setattr(owner, name, racing)
        await job.tick()
    assert got_ready and (await job.operation())["phase"] == "waking"
    # A Ready VM is taken at the next pass, not after a pause.
    await job.service.reconcile_once()
    await job.tick()
    done = await job.operation()
    assert job.deletes == []
    assert (done["phase"], done["wake_attempt"]) == ("ready", 0)
    vm = (await job.context())["vm"]
    assert vm["status"] == "ready" and not vm.get("retirement_cleanup_pending")


@pytest.mark.asyncio
async def test_a_ready_vm_does_not_wait_for_the_pause(db, monkeypatch):
    job = await waking_job(db, monkeypatch)
    await job.make_vm()
    await job.tick()
    paused = await job.operation()
    assert paused["retry_after"] is not None
    # Nothing to see yet, so a pass in the pause leaves the wake alone.
    await job.service.reconcile_once()
    assert (await job.operation())["claim_token"] == paused["claim_token"]
    assert await job.ready()
    assert await job.service.reconcile_once() == 1
    assert (await job.operation())["wake_ready_at"] is not None


async def creation_fails(db, request_id, *, minutes=0, **observation):
    """One replay of a creation, answered; ``minutes`` into an outage."""
    await db.execute(
        "UPDATE vm_creation_retries SET next_probe_at=clock_timestamp()"
        "-interval '1 second' WHERE request_id=$1",
        request_id,
    )
    store = VMCreationRetryStore(db)
    claim = next(
        row
        for row in await store.claim_due(limit=10)
        if row["request_id"] == request_id
    )
    await db.execute(
        "UPDATE vm_creation_retries SET transport_outage_started_at="
        "clock_timestamp()-$2::int*interval '1 minute' WHERE request_id=$1",
        request_id,
        minutes,
    )
    assert await store.apply_observation(
        request_id=str(request_id),
        claim_token=str(claim["claim_token"]),
        expected_revision=claim["revision"],
        observation=observation,
    )
    return await db.fetchval(
        "SELECT state FROM vm_creation_retries WHERE request_id=$1", request_id
    )


async def configuration_fails(db, owner, reason, *, minutes=0):
    """One try to read the VM's configuration from the controller fails."""
    store = VMCreationPreflightStore(db)
    path = "'{vm,creation_preflight,%s}'"
    await db.execute(
        "UPDATE jobs SET context=jsonb_set(context,"
        + path % "next_probe_at"
        + ",'1'::jsonb) WHERE id=$1",
        UUID(owner),
    )
    claim = (await store.claim_due(limit=1))[0]
    await db.execute(
        "UPDATE jobs SET context=jsonb_set(context,"
        + path % "outage_started_at"
        + ",to_jsonb(extract(epoch FROM clock_timestamp())-$2::int*60)) WHERE id=$1",
        UUID(owner),
        minutes,
    )
    assert await store.record_failure(claim, reason=reason)
    return await db.fetchval(
        "SELECT context#>>'{vm,creation_preflight,state}' FROM jobs WHERE id=$1",
        UUID(owner),
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "stage,refusal,shown",
    [
        ("creation", "retained_disk_changed", "disk_missing"),
        ("creation", "disk_unusable", "disk_unusable"),
        ("creation", "creation_evidence_unproven", "restore_failed"),
        ("configuration", "creation_configuration_unproven", "restore_failed"),
        ("configuration", "execution_manifest_changed", "execution_manifest_changed"),
        ("configuration", "job_admission_expired", "job_admission_expired"),
    ],
)
async def test_a_wake_that_cannot_go_on_says_what_stopped_it(
    db, monkeypatch, caplog, stage, refusal, shown
):
    job = await waking_job(db, monkeypatch)
    assert await job.answer(ANSWER)
    if stage == "creation":
        source = await job.ask_for_vm()

        async def fails():
            return await creation_fails(
                db, source["request_id"], outcome="blocked", reason=refusal
            )

    else:
        assert await job.tick() == 1

        async def fails():
            if refusal == "creation_configuration_unproven":
                return await configuration_fails(db, job.owner, refusal)
            # The Job was changed, or its time is over, while the VM slept.
            await db.execute(
                "UPDATE jobs SET context=jsonb_set(context,'{vm,creation_preflight}',"
                "context#>'{vm,creation_preflight}' || $2::jsonb) WHERE id=$1",
                UUID(job.owner),
                json.dumps({"state": "attention", "reason": refusal}),
            )
            return "attention"

    assert await fails() == "attention"
    for _ in range(2):
        await job.tick()
    row = await job.operation()
    assert (row["phase"], row["reason"], row["wake_attempt"]) == ("wake_held", shown, 0)
    # A waiting IDE tab ends; the answer's wish to run stays.
    assert row["wake_requested"] is False
    assert row["wake_execution_requested"] is True
    public = await job.public()
    assert (public["state"], public["reason_code"]) == ("wake_held", shown)
    assert job.deletes == [] and job.made == []
    assert (await job.context())["queued_feedback"] == ANSWER
    assert held(caplog, job.owner, level=logging.WARNING).count(shown) == 1

    # "Continue to try again" is true: a new wish asks once more, and only once.
    assert await job.answer("Again, please.")
    await job.tick()
    row = await job.operation()
    if shown not in {"restore_failed", "disk_unusable"}:
        assert (row["phase"], row["reason"]) == ("wake_held", shown)
        return
    assert (row["phase"], row["reason"]) == ("waking", "vm_start_pending")
    assert await fails() == "attention"
    for _ in range(2):
        await job.tick()
    row = await job.operation()
    assert (row["phase"], row["reason"]) == ("wake_held", shown)
    assert row["wake_requested"] is False and row["wake_attempt"] == 0


@pytest.mark.asyncio
@pytest.mark.parametrize("creation", ["queued", "attention", "succeeded"])
async def test_a_time_limit_that_passes_before_the_vm_is_made_is_named(
    db, monkeypatch, caplog, creation
):
    """With quotas the creation stops then; without them nobody touches it."""
    job = await waking_job(db, monkeypatch)
    assert await job.answer(ANSWER)
    source = await job.ask_for_vm()
    await job.tick()
    assert (await job.operation())["reason"] == "vm_start_pending"
    if creation == "attention":
        assert (
            await creation_fails(
                db, source["request_id"], outcome="blocked", reason="unproven"
            )
            == "attention"
        )
    elif creation == "succeeded":
        await job.grant(source)
    async with db.acquire() as conn, conn.transaction():
        # Only time does this: the deadline itself never changes.
        await conn.execute("SET LOCAL session_replication_role=replica")
        await conn.execute(
            "UPDATE vm_creation_retries SET admission_deadline=clock_timestamp()"
            "-interval '1 second' WHERE request_id=$1",
            source["request_id"],
        )
    if creation == "succeeded":
        # The limit is for the start: a VM that is made may still get ready.
        await job.tick()
        assert (await job.operation())["reason"] == "vm_start_pending"
        assert await job.ready()
        await job.tick()
        await job.tick()
        assert (await job.operation())["phase"] == "ready"
        return
    for _ in range(2):
        assert await job.tick() == 0
        row = await job.operation()
        assert (row["phase"], row["reason"], row["wake_attempt"]) == (
            "wake_held",
            "job_admission_expired",
            0,
        )
        # A waiting IDE tab ends; the answer is kept.
        assert row["wake_requested"] is False
    assert (await job.public())["reason_code"] == "job_admission_expired"
    assert (await job.context())["queued_feedback"] == ANSWER
    assert held(caplog, job.owner, level=logging.WARNING) == ["job_admission_expired"]


@pytest.mark.asyncio
@pytest.mark.parametrize("stage", ["configuration", "creation"])
async def test_a_controller_outage_does_not_end_the_wake_of_a_job(
    db, monkeypatch, caplog, stage
):
    job = await waking_job(db, monkeypatch)
    before = await job.operation()
    if stage == "creation":
        source = await job.ask_for_vm()

        async def outage(minutes):
            return await creation_fails(
                db, source["request_id"], minutes=minutes, outcome="transport_unknown"
            )

    else:
        assert await job.tick() == 1

        async def outage(minutes):
            return await configuration_fails(
                db, job.owner, "controller_unavailable", minutes=minutes
            )

    # Hours: every quarter of an hour the creation gives up, the wake does not.
    for again in (0, 1, 2):
        assert await outage(16) == "attention"
        assert await job.tick() == 0
        row = await job.operation()
        assert (row["phase"], row["reason"], row["wake_attempt"]) == (
            "waking",
            "start_timed_out",
            0,
        )
        assert row["wake_requested"] is True
        assert row["wake_request_id"] == before["wake_request_id"]
        assert await job.public() == {
            "state": "waking",
            "reason_code": "start_timed_out",
        }
        # The trouble keeps its name while the controller is asked again.
        await job.tick()
        assert (await job.operation())["reason"] == "start_timed_out"
        # The second time it is worth a look, and said once.
        assert held(caplog, job.owner, level=logging.WARNING) == (
            ["controller_unavailable"] if again else []
        )

    # The controller is back. Nobody has to do anything.
    if stage == "configuration":
        source = await resolve_wake(
            db, monkeypatch, job.policy, await job.operation(), job.identity
        )
    await job.grant(source)
    await job.tick()
    assert await job.ready()
    await job.tick()
    await job.tick()
    assert (await job.operation())["phase"] == "ready"
    assert len(job.made) == 1 and job.deletes == []
    assert "restore_failed" not in held(caplog, job.owner)


@pytest.mark.asyncio
@pytest.mark.parametrize("ending", ["it runs late", "it is ready late"])
async def test_a_vm_whose_launcher_does_not_run_is_not_given_back(
    db, monkeypatch, ending
):
    """Its reservation cannot be closed yet, and a mark would keep it for good."""
    job = await waking_job(db, monkeypatch)
    vm = await job.make_vm(seconds_ago=901, bound=False)
    for pause in (60, 120, 240):
        assert await job.tick() == 0
        row = await job.operation()
        assert (row["phase"], row["reason"], row["wake_attempt"]) == (
            "wake_held",
            "start_timed_out",
            0,
        )
        assert (row["retry_after"] - row["last_progress_at"]).total_seconds() == (
            pytest.approx(pause, abs=1)
        )
        # A waiting IDE tab ends.
        assert row["wake_requested"] is False
        assert (await job.public())["reason_code"] == "start_overdue"
    assert job.deletes == []
    assert not (await job.context())["vm"].get("retirement_cleanup_pending")

    await job.bind(vm)
    if ending == "it is ready late":
        assert await job.ready()
        # In the middle of a pause.
        assert await job.service.reconcile_once() == 1
        await job.tick()
        assert (await job.operation())["phase"] == "ready" and job.deletes == []
        return
    assert await job.tick() == 1
    row = await job.operation()
    assert len(job.deletes) == 1 and row["wake_attempt"] == 1
    assert (row["phase"], row["wake_requested"]) == ("waking", True)


@pytest.mark.asyncio
async def test_a_vm_that_was_started_again_before_it_was_ready_is_not_given_back(
    db, monkeypatch
):
    job = await waking_job(db, monkeypatch)
    vm = await job.make_vm(seconds_ago=901)
    # KubeVirt replaced the machine: the reservation names the first one.
    assert await db.merge_vm_context_if_provision_generation(
        job.owner, vm["generation"], {"vmi_uid": str(uuid4())}
    )
    assert await job.tick() == 0
    row = await job.operation()
    assert (row["phase"], row["reason"]) == ("wake_held", "start_timed_out")
    assert job.deletes == []
    assert not (await job.context())["vm"].get("retirement_cleanup_pending")


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "code,shown,passing",
    [
        ("vm_provisioning_exhausted", "vm_provisioning_exhausted", False),
        ("retained_disk_changed", "disk_missing", False),
        ("execution_manifest_changed", "execution_manifest_changed", False),
        ("workspace_recovery_held", "workspace_recovery_held", False),
        ("job_control_busy", "job_control_busy", True),
        ("job_completion_pending", "job_completion_pending", True),
        ("predecessor_cleanup_pending", "predecessor_cleanup_pending", True),
    ],
)
async def test_a_refused_start_is_held_with_its_own_reason(
    db, monkeypatch, caplog, code, shown, passing
):
    caplog.set_level(logging.INFO, logger=LIFECYCLE)
    job = await waking_job(db, monkeypatch)
    if code == "vm_provisioning_exhausted":
        await db.execute(
            in_vm("jobs", "context", job.owner, "vm,provision_attempts", 3)
        )
    else:
        job.service.provisioner.create_vm = AsyncMock(
            side_effect=VMCreationRetryConflict(code)
        )
    final = shown in {"disk_missing", "execution_manifest_changed"}
    for pause in (900, 900, 900) if final else (60, 120, 240):
        assert await job.tick() == 0
        row = await job.operation()
        assert (row["phase"], row["reason"]) == (
            "waking" if passing else "wake_held",
            shown,
        )
        assert (row["retry_after"] - row["last_progress_at"]).total_seconds() == (
            pytest.approx(pause, abs=1)
        )
    assert row["wake_attempt"] == 0 and row["wake_requested"] is passing
    assert held(caplog, job.owner) == [shown]
    assert held(caplog, job.owner, level=logging.WARNING) == (
        [] if passing else [shown]
    )
    assert not [record for record in caplog.records if record.exc_info]

    # A new wish of a person does not start the ten minutes anew.
    assert await job.answer(ANSWER)
    for wait in job.service._waits:
        job.service._waits[wait] -= timedelta(minutes=10)
    for _ in range(2):
        assert await job.tick() == 0
        assert (await job.operation())["phase"] == "wake_held"
    assert held(caplog, job.owner, level=logging.WARNING) == [shown]


@pytest.mark.asyncio
async def test_a_wake_goes_on_soon_after_a_clean_up_has_ended(db, monkeypatch):
    job = await waking_job(db, monkeypatch)
    await db.execute(CLEANUP.format(kind="job", owner=job.owner))
    assert await job.tick() == 0
    row = await job.operation()
    assert (row["phase"], row["reason"]) == (
        "wake_held",
        "workspace_cleanup_already_admitted",
    )
    assert (row["retry_after"] - row["last_progress_at"]).total_seconds() == (
        pytest.approx(60, abs=1)
    )
    await db.execute(
        "UPDATE vm_workspace_cleanup_admissions SET outcome='completed',"
        "completed_at=clock_timestamp() WHERE owner_id=$1 AND source='test'",
        UUID(job.owner),
    )
    source = await job.ask_for_vm()
    await job.grant(source)
    assert await job.ready()
    await job.tick()
    await job.tick()
    assert (await job.operation())["phase"] == "ready"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "wish", ["a reply", "a resume", "an opened tab", "a reply before the last"]
)
async def test_a_wish_during_the_last_give_back_starts_again(db, monkeypatch, wish):
    job = await waking_job(db, monkeypatch)
    attempt = 3 if wish == "a reply before the last" else 4
    await db.execute(
        "UPDATE vm_idle_operations SET wake_attempt=$2 WHERE id=$1", job.id, attempt
    )
    job.dispositions = ["process_zero_unproven"]
    await job.make_vm(seconds_ago=901)
    await job.tick()
    before = await job.operation()
    assert (await job.context())["vm"]["retirement_cleanup_pending"] is True
    if wish.startswith("a reply"):
        assert await job.answer(ANSWER)
    else:
        assert await job.service.store.request_wake(
            job.owner, execution_requested=wish == "a resume"
        )
    await db.execute(
        in_vm("jobs", "context", job.owner, "vm,retirement_retry_after", 1)
    )
    assert await job.tick() == 1
    row = await job.operation()
    if wish == "an opened tab":
        # A tab asks again and again; it must not lift the limit.
        assert (row["phase"], row["reason"]) == ("suspended", "workspace_start_failed")
        return
    assert (row["phase"], row["wake_requested"]) == ("waking", True)
    assert row["wake_generation"] not in (None, before["wake_generation"])
    if wish == "a reply before the last":
        assert row["wake_attempt"] == 4
        return
    assert (row["wake_attempt"], row["reason"]) == (0, None)
    if wish == "a reply":
        assert (await job.context())["queued_feedback"] == ANSWER
    # It is one wish: the next five starts end the ordinary way.
    await job.fail_five_starts()
    assert (await job.operation())["phase"] == "suspended"


@pytest.mark.asyncio
@pytest.mark.parametrize("attempts", [1, 3])
async def test_the_dispatcher_waits_between_the_give_back_and_the_sleep(
    db, monkeypatch, attempts
):
    job = await waking_job(db, monkeypatch)
    await job.make_vm(seconds_ago=901)
    with monkeypatch.context() as dying:
        dying.setattr(
            VMIdleLifecycleStore,
            "return_to_sleep_on_conn",
            AsyncMock(side_effect=ConnectionError("the process is gone")),
        )
        await job.tick()

    async def decision():
        """What the dispatcher does with this Job, had it been paused."""
        row = {"id": job.owner, "context": await job.context()}
        assert await handle_creation_pending(row, db=db) is False
        vm = row["context"]["vm"]
        return vm["status"], vm_provisioning_decision(
            vm,
            provision_attempts=vm["provision_attempts"],
            max_provision_attempts=attempts,
            now=datetime.now(timezone.utc).timestamp(),
            timeout_s=600,
        )

    assert await decision() == ("deleted", "wait")
    assert await job.tick() == 1
    assert await decision() == ("suspended", "wait")


@pytest.mark.asyncio
async def test_jobs_that_sleep_for_good_leave_a_place_for_one_that_waits(
    db, monkeypatch
):
    job = await waking_job(db, monkeypatch)
    waiting, sleeping = UUID(job.owner), [uuid4() for _ in range(20)]
    assert await job.answer(ANSWER)
    async with db.acquire() as conn, conn.transaction():
        await conn.execute("SET LOCAL session_replication_role=replica")
        for table, column in (("jobs", "id"), ("vm_idle_operations", "owner_id")):
            await conn.execute(
                f"CREATE TEMP TABLE copies ON COMMIT DROP AS SELECT * FROM {table} "
                f"WHERE {column}=$1",
                waiting,
            )
            for owner in sleeping:
                if table == "jobs":
                    await conn.execute(
                        "UPDATE copies SET id=$1,freeze_data=jsonb_set("
                        "freeze_data,'{route_id}',to_jsonb($2::text))",
                        owner,
                        str(uuid4()),
                    )
                else:
                    await conn.execute(
                        "UPDATE copies SET id=gen_random_uuid(),owner_id=$1,"
                        "phase='suspended',reason='workspace_start_failed',"
                        "wake_requested=false,wake_id=NULL,wake_generation=NULL,"
                        "wake_request_id=NULL",
                        owner,
                    )
                await conn.execute(f"INSERT INTO {table} SELECT * FROM copies")
            await conn.execute("DROP TABLE copies")
        # The one that waits has no text and no wake: its notice was lost.
        await conn.execute("DELETE FROM vm_idle_operations WHERE owner_id=$1", waiting)
        await conn.execute(
            "UPDATE jobs SET context=context-'queued_feedback' WHERE id=$1", waiting
        )
        await conn.execute(
            "INSERT INTO job_message_routes(route_id,job_id,thread_id,state,blocking,"
            "resolved_at) SELECT (freeze_data->>'route_id')::uuid,id,'d78144',"
            "'timed_out',true,now()-CASE WHEN id=$1 THEN interval '1 minute' "
            "ELSE interval '1 day' END FROM jobs WHERE status='waiting_for_reply'",
            waiting,
        )
    routes = await db.list_timed_out_routes_still_frozen(limit=20)
    assert [str(route["job_id"]) for route in routes] == [str(waiting)]

    # A sleeping Job whose text is gone needs its notice again.
    await db.execute(
        "UPDATE jobs SET context=context-'queued_feedback' WHERE id=$1", sleeping[0]
    )
    routes = await db.list_timed_out_routes_still_frozen(limit=20)
    assert [str(route["job_id"]) for route in routes] == [
        str(sleeping[0]),
        str(waiting),
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize("cleaning", [False, True])
async def test_the_dispatcher_leaves_the_vm_of_an_open_wake_alone(
    db, monkeypatch, cleaning
):
    job = await waking_job(db, monkeypatch)
    await job.make_vm(seconds_ago=700)
    vm = (await job.context())["vm"]
    if cleaning:
        vm["retirement_cleanup_pending"] = True
    recovery_store = SimpleNamespace(acquire_cleanup_permit=AsyncMock())
    assert await handle_provisioning_wait(
        "recycle",
        job.owner,
        vm,
        db=db,
        provisioner=job.service.provisioner,
        recovery_store=recovery_store,
        now=datetime.now(timezone.utc).timestamp(),
    )
    recovery_store.acquire_cleanup_permit.assert_not_awaited()
    assert job.deletes == []
    assert (await job.context())["vm"].get("retirement_cleanup_pending") is not True


class WakingSession:
    """A pinned Session whose VM falls asleep, and the cluster of its wake."""

    def __init__(self, db, thread_id, operation, identity):
        self.db, self.owner, self.id = db, thread_id, operation["id"]
        self.admitted, self.identity = operation, identity
        self.made = []
        self.creation = ("succeeded", "creation_adopted")
        self.service = VMIdleLifecycleService(
            db,
            # Nothing here can stop a VM: a Session's wake may never ask for it.
            SimpleNamespace(
                mode="off",
                lifecycle_available=False,
                attest_workspace_runtime=self._attest,
                vm_takes_its_disk=answers(False),
            ),
            None,
            thread_workspace_suspension=SimpleNamespace(
                restore_thread_workspace=self._restore
            ),
        )

    async def _attest(self, _owner, **_kwargs):
        vm = await self.vm()
        return SimpleNamespace(
            workspace_generation=vm["provision_generation"],
            vm_uid=vm["vm_uid"],
            vmi_uid=vm["vmi_uid"],
            launcher_pod_uid=vm["active_pod_uid"],
            rootdisk_pvc_uid=vm["rootdisk_pvc_uid"],
        )

    async def operation(self):
        return await self.service.store.get_operation(str(self.id))

    async def vm(self):
        row = await self.db.get_thread(str(self.owner))
        return json.loads(row["metadata"])["vm"]

    async def public(self):
        owner = str(self.owner)
        return (
            await read_vm_idle_states(self.db, owner_kind="thread", owner_ids=[owner])
        )[owner]

    async def fall_asleep(self):
        """The release as the tests of the pinned Session prove it."""
        db, owner, operation = self.db, str(self.owner), self.admitted
        row = await db.get_thread(owner)
        context = json.loads(row["runtime_retirement_context"])
        assert await db.acknowledge_pinned_thread_local_quiescence(
            owner,
            expected_runtime_generation=str(operation["thread_runtime_generation"]),
            expected_retirement_token=str(operation["thread_retirement_token"]),
            expected_agent_id=context["agent_id"],
            expected_attach_token=context["runtime_attach_token"],
            expected_settle_status="suspended",
            expected_quiescence_protocol="workspace_actuator_zero_v1",
            expected_workspace_generation=self.identity["generation"],
            expected_workspace_runtime_incarnation=self.identity["vm_uid"],
        )
        assert await db.settle_pinned_thread_retirement(
            owner,
            token=str(operation["thread_retirement_token"]),
            generation=str(operation["thread_runtime_generation"]),
            final_status="suspended",
        )
        await db.execute(
            "UPDATE threads SET metadata=jsonb_set(metadata,'{vm}',"
            "metadata->'vm' || $2::jsonb) WHERE id=$1",
            self.owner,
            json.dumps(
                {"status": "suspending", "_suspend_remote_io_closed": str(self.id)}
            ),
        )
        await db.execute(
            "INSERT INTO managed_repository_process_zero_receipts "
            "(owner_kind,owner_id,scope,provisioner,runtime_incarnation) "
            "VALUES('thread',$1,'vm','vm',$2)",
            self.owner,
            self.identity["generation"],
        )
        assert await self.service.store.record_thread_agent_stop(
            str(self.id),
            evidence={
                "version": 1,
                "pod": json.loads(operation["thread_agent_pod_identity"]),
                "disposition": "exact_absent",
                "retirement_token": str(operation["thread_retirement_token"]),
                "controller_authenticated": True,
            },
        )
        assert await self.service.store.complete_release(
            str(self.id), evidence=self.stopped()
        )
        return self

    def stopped(self):
        return {
            "version": 1,
            "kind": "vm_idle_physical_stop",
            "operation_id": str(self.id),
            **self.identity,
            "vm_absent": True,
            "vmi_absent": True,
            "launcher_absent": True,
            "retained_pvc": True,
            "controller_authenticated": True,
            "same_generation_replacement": False,
        }

    async def _restore(self, owner, *, wake_operation_id):
        """The one start of this wake: its VM record and its creation."""
        db, operation = self.db, await self.operation()
        thread = await db.get_thread(owner)
        generation = str(operation["wake_generation"])
        proposed = VMProvisioner._fresh_provision_ctx()
        proposed.update(
            status="provisioning",
            provision_generation=generation,
            idle_wake_operation_id=wake_operation_id,
            idle_wake_request_id=str(operation["wake_request_id"]),
            creation_request_id=str(operation["wake_request_id"]),
            idle_predecessor_pvc_uid=self.identity["pvc_uid"],
        )
        assert await db.begin_pinned_thread_vm_provisioning(
            owner,
            expected_runtime_generation=str(thread["runtime_generation"]),
            expected_agent_id=None,
            expected_attach_token=None,
            expected_vm_context=json.loads(thread["metadata"])["vm"],
            provision_context=proposed,
            wake_operation_id=wake_operation_id,
        )
        request = {
            "job_id": owner,
            "entity_type": "thread",
            "provision_generation": generation,
            "vm_image": "registry.example/session:1",
        }
        configuration = whole_launcher_configuration()
        vm = {key: str(uuid4()) for key in ("vm_uid", "vmi_uid", "launcher_uid")}
        admission, made = uuid4(), self.creation[0] == "succeeded"
        await db.execute(
            "INSERT INTO vm_workspace_cleanup_admissions "
            "(id,owner_kind,owner_id,pvc_uid,source,request_id,intent_digest,"
            "completed_at,outcome) VALUES($1,'thread',$2,$3,'vm_creation',$4,"
            "'fixture',clock_timestamp(),'completed')",
            admission,
            self.owner,
            UUID(self.identity["pvc_uid"]),
            uuid4(),
        )
        await db.execute(
            "INSERT INTO vm_creation_retries "
            "(request_id,owner_kind,thread_id,thread_runtime_generation,"
            "thread_wake_operation_id,provision_generation,origin,request_digest,"
            "canonical_request,controller_configuration_digest,"
            "controller_configuration,creation_admission_id,expected_pvc_uid,state,"
            "reason,observed_vm_uid,observed_pvc_uid,resolved_at) "
            "VALUES($1,'thread',$2,$3,$4,$5,'resume',$6,$7::jsonb,$8,$9::jsonb,$10,"
            "$11::uuid,$12,$15,$13,"
            "CASE WHEN $14 THEN $11::uuid END,"
            "CASE WHEN $14 THEN clock_timestamp() END)",
            operation["wake_request_id"],
            self.owner,
            thread["runtime_generation"],
            self.id,
            operation["wake_generation"],
            canonical_request_digest(request),
            json.dumps(request),
            canonical_configuration_digest(configuration),
            json.dumps(configuration),
            admission,
            UUID(self.identity["pvc_uid"]),
            self.creation[0],
            UUID(vm["vm_uid"]) if made else None,
            made,
            self.creation[1],
        )
        self.made.append(vm)
        return True

    async def creation_is(self, state, reason=None, **facts):
        """The controller's side of this wake's one creation goes on."""
        for step in ("reconciling", state):
            await self.db.execute(
                "UPDATE vm_creation_retries SET state=$2,reason=$3,"
                "revision=revision+1,updated_at=clock_timestamp()"
                + "".join(f",{key}={value}" for key, value in facts.items())
                * (step == state)
                + " WHERE thread_wake_operation_id=$1",
                self.id,
                step,
                reason,
            )

    async def vm_is_made(self):
        await self.creation_is(
            "succeeded",
            "creation_adopted",
            observed_vm_uid=f"'{self.made[-1]['vm_uid']}'::uuid",
            observed_pvc_uid="expected_pvc_uid",
            resolved_at="clock_timestamp()",
        )

    async def made_ago(self, seconds):
        await self.db.execute(
            "UPDATE vm_creation_retries SET "
            "resolved_at=clock_timestamp()-$2::int*interval '1 second' "
            "WHERE thread_wake_operation_id=$1",
            self.id,
            seconds,
        )

    async def ready(self):
        vm, operation = self.made[-1], await self.operation()
        generation = str(operation["wake_generation"])
        return await self.db.merge_thread_vm_context_if_provision_generation(
            str(self.owner),
            generation,
            {
                "status": "ready",
                "identity_authenticated": True,
                "identity_provision_generation": generation,
                "vm_uid": vm["vm_uid"],
                "vmi_uid": vm["vmi_uid"],
                "active_pod_uid": vm["launcher_uid"],
                "rootdisk_pvc_uid": self.identity["pvc_uid"],
                "ssh_ready_source": "provisioner_probe",
                "ssh_host": "10.42.0.93",
                "ssh_port": 22,
                "ssh_host_key_fingerprint": "SHA256:" + "A" * 43,
            },
        )

    async def tick(self):
        await time_passes(self.db, self.id)
        return await self.service.reconcile_once()


async def paused_session(db, monkeypatch):
    """A Session with a VM, 16 minutes after its last turn ended."""
    thread_id, body, identity = await ready_pinned_thread(db, monkeypatch)
    await update_thread_status(
        str(thread_id),
        body,
        dependencies=SimpleNamespace(db=db, thread_accepts_runtime=lambda _row: True),
    )
    episode = json.loads(
        await db.fetchval(
            "SELECT workspace_idle_episode FROM threads WHERE id=$1", thread_id
        )
    )
    episode["episode_id"] = str(uuid4())
    episode["entered_at"] = (
        datetime.now(timezone.utc) - timedelta(minutes=16)
    ).isoformat()
    await db.execute(
        "UPDATE threads SET workspace_idle_revision=2,"
        "workspace_idle_episode=$2::jsonb WHERE id=$1",
        thread_id,
        json.dumps(episode),
    )
    request = {
        "episode_id": episode["episode_id"],
        "revision": 2,
        "identity": identity,
        "turn_quiescent": True,
    }
    return thread_id, request


async def releasing_session(db, monkeypatch):
    thread_id, request = await paused_session(db, monkeypatch)
    operation = await VMIdleLifecycleStore(db).admit_thread_release(
        str(thread_id), **request
    )
    assert operation is not None
    return WakingSession(db, thread_id, operation, request["identity"])


@pytest.mark.asyncio
async def test_a_session_wake_is_probed_with_growing_pause(
    session_db,  # noqa: F811
    monkeypatch,
    caplog,
):
    caplog.set_level(logging.INFO, logger=LIFECYCLE)
    session = await (await releasing_session(session_db, monkeypatch)).fall_asleep()
    store = session.service.store
    assert await store.request_thread_wake(
        str(session.owner), execution_requested=False
    )
    assert await session.tick() == 1 and len(session.made) == 1

    probes = [(0, 60), (60, 120), (180, 240), (420, 480), (900, 900), (1800, 900)]
    for age, pause in probes:
        await session.made_ago(age)
        assert await session.tick() == 0
        row = await session.operation()
        late = age >= 900
        assert (row["retry_after"] - row["last_progress_at"]).total_seconds() == (
            pytest.approx(pause, abs=1)
        )
        assert (row["phase"], row["reason"]) == (
            ("wake_held", "start_timed_out") if late else ("waking", "vm_start_pending")
        )
        # A waiting IDE tab ends once the start is late.
        assert row["wake_requested"] is not late
        public = await session.public()
        assert (public["state"], public.get("reason_code")) == (
            ("wake_held", "start_overdue") if late else ("waking", None)
        )
    assert len(session.made) == 1 and row["wake_attempt"] == 0
    assert held(caplog, session.owner, level=logging.INFO) == ["vm_start_pending"]
    assert held(caplog, session.owner, level=logging.WARNING) == ["start_timed_out"]

    # It got ready after all: taken at the next pass, in the middle of a pause.
    assert await session.ready()
    assert await session.service.reconcile_once() == 1
    row = await session.operation()
    assert (row["phase"], row["reason"]) == ("waking", None)
    assert row["wake_ready_at"] is not None
    assert await session.tick() == 1
    assert (await session.operation())["phase"] == "ready"
    assert len(session.made) == 1


@pytest.mark.asyncio
async def test_a_late_session_is_held_at_its_deadline(
    session_db,  # noqa: F811
    monkeypatch,
):
    session = await (await releasing_session(session_db, monkeypatch)).fall_asleep()
    session.creation = ("queued", None)
    assert await session.service.store.request_thread_wake(
        str(session.owner), execution_requested=False
    )
    assert await session.tick() == 1

    async def look():
        assert await session.tick() == 0
        row = await session.operation()
        pause = (row["retry_after"] - row["last_progress_at"]).total_seconds()
        return row["phase"], round(pause)

    # The pause grows for a VM that is there, not while one is waited for.
    for _ in range(3):
        assert await look() == ("waking", 60)
    await session.vm_is_made()

    age, phase = 30, None
    while phase != "wake_held":
        await session.made_ago(age)
        phase, pause = await look()
        assert phase == "waking" or 900 <= age <= 905, age
        age += pause
    assert (await session.operation())["reason"] == "start_timed_out"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "refusal,shown",
    [
        ("retained_disk_changed", "disk_missing"),
        ("disk_unusable", "disk_unusable"),
        ("vm_creation_retry_blocked", "restore_failed"),
    ],
)
async def test_a_session_whose_vm_cannot_be_made_says_what_stopped_it(
    session_db,  # noqa: F811
    monkeypatch,
    refusal,
    shown,
):
    session = await (await releasing_session(session_db, monkeypatch)).fall_asleep()
    session.creation = ("attention", refusal)
    store = session.service.store
    assert await store.request_thread_wake(str(session.owner), execution_requested=True)
    await session.tick()
    for _ in range(2):
        assert await session.tick() == 0
    row, public = await session.operation(), await session.public()
    assert (row["phase"], row["reason"]) == ("wake_held", shown)
    assert row["wake_requested"] is False and row["wake_execution_requested"] is True
    assert (public["state"], public["reason_code"]) == ("wake_held", shown)

    # Who asks for the workspace again tries again, where that can help.
    assert await store.request_thread_wake(str(session.owner), execution_requested=True)
    await session.tick()
    row = await session.operation()
    assert (row["phase"], row["reason"]) == (
        ("waking", "vm_start_pending")
        if shown in {"restore_failed", "disk_unusable"}
        else ("wake_held", shown)
    )
    assert len(session.made) == 1


@pytest.mark.asyncio
async def test_a_controller_outage_does_not_end_the_wake_of_a_session(
    session_db,  # noqa: F811
    monkeypatch,
    caplog,
):
    session = await (await releasing_session(session_db, monkeypatch)).fall_asleep()
    session.creation = ("attention", "controller_unavailable")
    assert await session.service.store.request_thread_wake(
        str(session.owner), execution_requested=False
    )
    assert await session.tick() == 1
    for again in (False, True, True):
        if again:
            await session.creation_is("attention", "controller_unavailable")
        assert await session.tick() == 0
        row = await session.operation()
        assert (row["phase"], row["reason"], row["wake_attempt"]) == (
            "waking",
            "start_timed_out",
            0,
        )
        assert row["wake_requested"] is True
        assert (
            await session.db.fetchval(
                "SELECT state FROM vm_creation_retries "
                "WHERE thread_wake_operation_id=$1",
                session.id,
            )
            == "queued"
        )
    await session.vm_is_made()
    assert await session.ready()
    assert await session.service.reconcile_once() == 1
    assert await session.tick() == 1
    assert (await session.operation())["phase"] == "ready" and len(session.made) == 1
    # Said once, the second time.
    assert held(caplog, session.owner, level=logging.WARNING) == [
        "controller_unavailable"
    ]


# --- Every step that does not go on says why -------------------------------


@asynccontextmanager
async def undone(db, monkeypatch, sql=(), late=None):
    """One case on one connection; all it writes is rolled back after it.

    ``sql`` arranges the case with triggers off, so a state that only a race or
    another writer can make is written directly. ``late`` is ``(n, sql)``: it
    runs just before the n-th use of the database, as that other writer.
    """
    async with db.acquire() as conn:
        outer = conn.transaction()
        await outer.start()

        async def arrange(statements):
            await conn.execute("SET LOCAL session_replication_role=replica")
            for statement in (
                [statements] if isinstance(statements, str) else statements
            ):
                await conn.execute(statement)
            await conn.execute("SET LOCAL session_replication_role=origin")

        used = 0

        @asynccontextmanager
        async def shared():
            nonlocal used
            used += 1
            if late and used == late[0]:
                await arrange(late[1])
            yield conn

        try:
            await arrange(sql)
            with monkeypatch.context() as patch:
                patch.setattr(db, "acquire", shared)
                patch.setattr(lifecycle, "_logged_refusals", set())
                yield patch
        finally:
            await outer.rollback()


def refusal_log(caplog, owner):
    return [
        (record.levelno, record.getMessage().rsplit(": ", 1)[1])
        for record in caplog.records
        if record.name == LIFECYCLE
        and " held for " in record.getMessage()
        and str(owner) in record.getMessage()
    ]


async def refusals(db, monkeypatch, caplog, admit, owner, cases):
    """What the log says for each case of a refusal before the admission."""
    caplog.set_level(logging.DEBUG, logger=LIFECYCLE)
    said = {}
    for name, (reason, case) in cases.items():
        case = dict(case)
        about = case.pop("about", owner)
        before = case.pop("before", None)
        patches, env = case.pop("patch", ()), case.pop("env", {})
        arguments = case.pop("args", {})
        async with undone(db, monkeypatch, **case) as patch:
            for key, value in env.items():
                patch.setenv(key, value)
            for target, attribute, value in patches:
                patch.setattr(target, attribute, value)
            if before is not None:
                assert await before() is not None
            count = "SELECT count(*) FROM vm_idle_operations"
            rows = await db.fetchval(count)
            caplog.clear()
            # The sweeper asks every minute; the process says it once.
            for _ in range(1 if "late" in case else 2):
                assert await admit(**arguments) is None, name
            assert await db.fetchval(count) == rows, name
            said[name] = refusal_log(caplog, about)
    level = {"retained_network_profile_unproven": logging.WARNING}
    assert said == {
        name: [(level.get(reason, logging.INFO), reason)] if reason else []
        for name, (reason, _) in cases.items()
    }


def in_vm(table, column, owner, path, value):
    """SQL for one field of an owner's record."""
    return (
        f"UPDATE {table} SET {column}=jsonb_set({column},'{{{path}}}',"
        f"'{json.dumps(value)}'::jsonb) WHERE id='{owner}'"
    )


LEASE = (
    "INSERT INTO vm_idle_access_leases(owner_kind,owner_id,provision_generation,"
    "vm_uid,kind,claimed_by,expires_at,max_expires_at) VALUES('{kind}','{owner}',"
    "gen_random_uuid(),gen_random_uuid(),'ssh','test',"
    "now()+interval '1 minute',now()+interval '1 hour')"
)
REMOTE_OPERATION = (
    "INSERT INTO vm_remote_operation_leases(owner_kind,owner_id,operation_kind,"
    "protocol_version,workspace_tier,workspace_contract_digest,workspace_generation,"
    "vm_uid,launcher_pod_uid,ssh_host,ssh_port,ssh_host_key_fingerprint,claimed_by,"
    "lease_expires_at) VALUES('{kind}','{owner}','cloud_stage',1,'vm',repeat('a',64),"
    "gen_random_uuid(),'vm',gen_random_uuid(),'10.42.0.9',22,"
    "'SHA256:'||repeat('A',43),'test',now()+interval '1 minute')"
)
RECOVERY = (
    "INSERT INTO vm_workspace_recoveries(owner_kind,owner_id,"
    "workspace_contract_digest,cluster_name,reason_code,phase,first_observed_at,"
    "deadline_at) VALUES('{kind}','{owner}','d','c','workspace_runtime_not_ready',"
    "'paused_attention',now(),now()+interval '15 minutes')"
)
CLEANUP = (
    "INSERT INTO vm_workspace_cleanup_admissions(id,owner_kind,owner_id,source,"
    "request_id,intent_digest) VALUES(gen_random_uuid(),'{kind}','{owner}','test',"
    "gen_random_uuid(),'d')"
)


@pytest.mark.asyncio
async def test_every_refusal_has_a_reason_before_a_job_falls_asleep(
    db, monkeypatch, caplog
):
    _, retry, _, episode, identity = await charged_idle_wait(db, monkeypatch)
    owner = retry["job_id"]
    store = VMIdleLifecycleStore(db)
    request = {
        "job_id": str(owner),
        "episode_id": episode.episode_id,
        "revision": 1,
        "identity": identity,
    }

    async def admit(**changes):
        return await store.admit_release(**{**request, **changes})

    def context(path, value):
        return in_vm("jobs", "context", owner, path, value)

    def wait(path, value):
        return in_vm("jobs", "workspace_idle_episode", owner, path, value)

    stranger = str(uuid4())
    spec = f"UPDATE srw_execution_specs SET {{}} WHERE work_id='{owner}'"
    expired = datetime.now(timezone.utc) - timedelta(hours=1)
    cases = {
        "switched off": (
            "idle_release_disabled",
            {"env": {"WORKSPACE_IDLE_RELEASE_ENABLED": "false"}},
        ),
        "no revision": ("invalid_idle_request", {"args": {"revision": 0}}),
        "no launcher": (
            "runtime_identity_incomplete",
            {"args": {"identity": {**identity, "launcher_uid": None}}},
        ),
        "deleted": ("owner_missing", {"args": {"job_id": stranger}, "about": stranger}),
        "other lane": (
            "unsupported_lane",
            {"sql": f"UPDATE jobs SET execution_lane='other' WHERE id='{owner}'"},
        ),
        "no queue entry": (
            "work_queue_unproven",
            {"sql": f"DELETE FROM run_queue WHERE unit_id='{owner}'"},
        ),
        "changed under the lock": (
            "owner_changed",
            {
                # The count before the case, the probe, and now the lock.
                "late": (
                    3,
                    f"UPDATE jobs SET execution_lane='pinned' WHERE id='{owner}'",
                )
            },
        ),
        "asleep already": (
            "other_idle_operation_open",
            {"before": admit, "args": {"revision": 2}},
        ),
        "no manifest": (
            "execution_manifest_missing",
            {"sql": f"DELETE FROM srw_execution_specs WHERE work_id='{owner}'"},
        ),
        "another wait": ("wait_changed", {"args": {"episode_id": str(uuid4())}}),
        "a workspace of two": (
            "workspace_owner_ambiguous",
            {"sql": context("inherits_parent_workspace", True)},
        ),
        "not authenticated": (
            "identity_unverified",
            {"sql": context("vm,identity_authenticated", False)},
        ),
        "another machine": (
            "capture_identity_changed",
            {"args": {"identity": {**identity, "vmi_uid": str(uuid4())}}},
        ),
        "an approval without its source": (
            "phase_source_unproven",
            {"sql": wait("wait_kind", "human_approval")},
        ),
        "a review without its source": (
            "review_source_unproven",
            {"sql": wait("wait_kind", "human_review")},
        ),
        "no network profile": (
            "retained_network_profile_unproven",
            {"sql": context("vm,creation_preflight,request", {})},
        ),
        "another manifest": (
            "execution_manifest_changed",
            {"sql": spec.format("generation=generation+1")},
        ),
        "a decision under way": (
            "completion_control_active",
            {"sql": context("_completion_control_claim", {})},
        ),
        "out of time": (
            "job_admission_expired",
            {
                "sql": [
                    spec.format(
                        f"created_at='{expired - timedelta(hours=1)}'::timestamptz"
                    ),
                    context(
                        "vm,creation_preflight,admission_deadline",
                        expired.isoformat(),
                    ),
                    f"UPDATE vm_creation_retries SET admission_deadline='{expired}' "
                    f"WHERE job_id='{owner}'",
                ]
            },
        ),
        "nobody is asked": (
            "not_human_wait",
            {"sql": in_vm("jobs", "freeze_data", owner, "route_id", str(uuid4()))},
        ),
        "not due yet": (None, {"args": {"warm_seconds": 3600}}),
        "an open connection": (
            "active_workspace_access",
            {"sql": LEASE.format(kind="job", owner=owner)},
        ),
        "a remote step": (
            "remote_operation_active",
            {"sql": REMOTE_OPERATION.format(kind="job", owner=owner)},
        ),
        "a repair": (
            "recovery_hold",
            {"sql": RECOVERY.format(kind="job", owner=owner)},
        ),
        "a clean-up": (
            "cleanup_hold",
            {"sql": CLEANUP.format(kind="job", owner=owner)},
        ),
        "a subjob in the workspace": (
            "child_active",
            {
                "sql": "INSERT INTO jobs(id,description,status,parent_job_id,context) "
                f"VALUES(gen_random_uuid(),'child','created','{owner}',"
                """'{"inherits_parent_workspace": true}')"""
            },
        ),
        "a live talk": (
            "live_talk",
            {
                "sql": "INSERT INTO live_sessions(provider_session_id,origin,status,"
                f"job_id) VALUES('call','api','ringing','{owner}')"
            },
        ),
        "a finish under way": (
            "completion_pending",
            {
                "sql": "INSERT INTO job_completion_commands(id,job_id,report_seq,"
                "client_report_id,payload,payload_digest,accepted_lease_token,"
                "requested_by,deadline_at,code_version) VALUES(gen_random_uuid(),"
                f"'{owner}',1,gen_random_uuid(),'{{}}','d',1,'test',now(),'test')"
            },
        ),
        "an open IDE": (
            "active_workspace_access",
            {"sql": context("ide_session", {"status": "active"})},
        ),
    }
    await refusals(db, monkeypatch, caplog, admit, owner, cases)


@pytest.mark.asyncio
async def test_every_refusal_has_a_reason_before_a_pinned_job_falls_asleep(
    db, monkeypatch, caplog
):
    from orchestrator.services import pinned_job_delivery

    _, retry, _, episode, identity = await charged_pinned_idle_wait(db, monkeypatch)
    owner = retry["job_id"]
    store = VMIdleLifecycleStore(db)
    receipt = pinned_job_delivery.pinned_wait_receipt_on_conn

    async def rebound(*args, **kwargs):
        return {**await receipt(*args, **kwargs), "access_rebound": True}

    async def admit():
        return await store.admit_release(
            str(owner),
            episode_id=episode.episode_id,
            revision=1,
            identity=identity,
        )

    agent = f"(SELECT assigned_agent_id FROM jobs WHERE id='{owner}')"
    cases = {
        "no deliveries here": (
            "pinned_delivery_unavailable",
            {"sql": "ALTER TABLE pinned_job_deliveries RENAME TO elsewhere"},
        ),
        "no agent": (
            "pinned_agent_unassigned",
            {"sql": f"UPDATE jobs SET assigned_agent_id=NULL WHERE id='{owner}'"},
        ),
        "the agent is gone": (
            "pinned_agent_missing",
            {"sql": f"DELETE FROM agents WHERE id={agent}"},
        ),
        "the question is closed": (
            "reply_route_changed",
            {"sql": f"DELETE FROM job_message_routes WHERE job_id='{owner}'"},
        ),
        "no receipt": (
            "pinned_wait_receipt_unproven",
            {"sql": f"DELETE FROM pinned_job_wait_receipts WHERE job_id='{owner}'"},
        ),
        "no proof of the earlier stop": (
            "pinned_prior_stop_unproven",
            {"patch": [(pinned_job_delivery, "pinned_wait_receipt_on_conn", rebound)]},
        ),
        "another agent": (
            "pinned_agent_changed",
            {"env": {"AGENT_NAMESPACE": "elsewhere"}},
        ),
        "an agent with two jobs": (
            "pinned_agent_shared",
            {
                "sql": "INSERT INTO jobs(id,description,status,execution_lane,"
                "assigned_agent_id) VALUES(gen_random_uuid(),'other','processing',"
                f"'pinned',{agent})"
            },
        ),
    }
    await refusals(db, monkeypatch, caplog, admit, owner, cases)


@pytest.mark.asyncio
async def test_every_refusal_has_a_reason_before_a_session_falls_asleep(
    session_db,  # noqa: F811
    monkeypatch,
    caplog,
):
    from orchestrator.services import vm_resource_job_runtime

    db = session_db
    owner, request = await paused_session(db, monkeypatch)
    store = VMIdleLifecycleStore(db)
    identity = request["identity"]
    begin = db.begin_pinned_thread_retirement

    async def admit(thread_id=str(owner), **changes):
        return await store.admit_thread_release(thread_id, **{**request, **changes})

    async def unprotected(*args, **kwargs):
        return {**await begin(*args, **kwargs), "context": {}}

    def metadata(path, value):
        return in_vm("threads", "metadata", owner, path, value)

    def thread(change):
        return f"UPDATE threads SET {change} WHERE id='{owner}'"

    stranger = str(uuid4())
    cases = {
        "no launcher": (
            "runtime_identity_incomplete",
            {"args": {"identity": {**identity, "launcher_uid": None}}},
        ),
        "deleted": (
            "owner_missing",
            {"args": {"thread_id": stranger}, "about": stranger},
        ),
        "other lane": (
            "unsupported_lane",
            {"sql": thread("execution_lane='stateless'")},
        ),
        "asleep already": (
            "other_idle_operation_open",
            {"before": admit, "args": {"revision": 3}},
        ),
        "switched off": (
            "idle_release_disabled",
            {"env": {"WORKSPACE_IDLE_RELEASE_ENABLED": "false"}},
        ),
        "a turn runs": ("turn_in_flight", {"args": {"turn_quiescent": False}}),
        "a new message": ("owner_changed", {"sql": thread("status='active'")}),
        "not due yet": (
            None,
            {
                "sql": in_vm(
                    "threads",
                    "workspace_idle_episode",
                    owner,
                    "entered_at",
                    datetime.now(timezone.utc).isoformat(),
                )
            },
        ),
        "another pause": ("not_human_wait", {"args": {"episode_id": str(uuid4())}}),
        "not authenticated": (
            "identity_unverified",
            {"sql": metadata("vm,identity_authenticated", False)},
        ),
        "another machine": (
            "capture_identity_changed",
            {"args": {"identity": {**identity, "vmi_uid": str(uuid4())}}},
        ),
        "an open IDE": (
            "active_workspace_access",
            {"sql": metadata("ide_session", {"status": "idle"})},
        ),
        "another agent": (
            "session_agent_changed",
            {"sql": f"UPDATE agents SET hostname='other' WHERE thread_id='{owner}'"},
        ),
        "a message under way": (
            "input_pending",
            {
                "sql": "INSERT INTO thread_input_deliveries(delivery_id,thread_id,"
                "message_id,source) VALUES(gen_random_uuid(),"
                f"'{owner}',gen_random_uuid(),'test')"
            },
        ),
        "a control under way": (
            "control_pending",
            {
                "sql": "INSERT INTO thread_control_requests(thread_id,request_seq,"
                "client_request_id,verb,requested_by) "
                f"VALUES('{owner}',1,gen_random_uuid(),'interrupt','test')"
            },
        ),
        "a question to the person": (
            "permission_pending",
            {
                "sql": "INSERT INTO thread_permission_requests(thread_id,tool_call_id,"
                f"tool_name) VALUES('{owner}','call','tool')"
            },
        ),
        "a child session": (
            "child_active",
            {
                "sql": "INSERT INTO threads(id,kind,parent_thread_id,status) "
                f"VALUES(gen_random_uuid(),'subagent','{owner}','active')"
            },
        ),
        "an open connection": (
            "active_workspace_access",
            {"sql": LEASE.format(kind="thread", owner=owner)},
        ),
        "a remote step": (
            "remote_operation_active",
            {"sql": REMOTE_OPERATION.format(kind="thread", owner=owner)},
        ),
        "a repair": (
            "recovery_hold",
            {"sql": RECOVERY.format(kind="thread", owner=owner)},
        ),
        "a clean-up": (
            "cleanup_hold",
            {"sql": CLEANUP.format(kind="thread", owner=owner)},
        ),
        "a machine nobody pays for": (
            "resource_idle_charge_unproven",
            {
                "patch": [
                    (vm_resource_job_runtime, "configured_enforcement_policy", object)
                ]
            },
        ),
        "a creation that is not done": (
            "vm_creation_unproven",
            {
                "sql": "INSERT INTO vm_creation_retries(request_id,owner_kind,"
                "thread_id,thread_runtime_generation,provision_generation,origin,"
                "request_digest,canonical_request,controller_configuration_digest,"
                "controller_configuration,state,reason) "
                "SELECT gen_random_uuid(),'thread',id,"
                f"runtime_generation,'{identity['generation']}','initial',"
                "'sha256:'||repeat('a',64),'{}','sha256:'||repeat('a',64),'{}',"
                "'queued','r' "
                f"FROM threads WHERE id='{owner}'"
            },
        ),
        "an end under way": (
            "retirement_refused",
            {
                "patch": [
                    (
                        db,
                        "begin_pinned_thread_retirement",
                        AsyncMock(return_value={"state": "refused"}),
                    )
                ]
            },
        ),
        "an end that lost": (
            "retirement_refused",
            {
                "patch": [
                    (
                        db,
                        "authorize_pinned_thread_retirement",
                        AsyncMock(return_value=False),
                    )
                ]
            },
        ),
        "an agent nobody protects": (
            "agent_pod_unprotected",
            {"patch": [(db, "begin_pinned_thread_retirement", unprotected)]},
        ),
    }
    await refusals(db, monkeypatch, caplog, admit, owner, cases)


async def held_steps(db, monkeypatch, caplog, waking, step, cases):
    """The reason each case of a claimed step stores, and what the log says.

    ``waking`` is a WakingJob or a WakingSession. ``holds`` answers whether the
    claim is still ours, look after look; a list that ends answers no.
    """
    caplog.set_level(logging.INFO, logger=LIFECYCLE)
    said, expected = {}, {}
    for name, (reason, case) in cases.items():
        case = dict(case)
        patches, changes = case.pop("patch", ()), case.pop("operation", {})
        holds = case.pop("holds", None)
        phase = case.pop("phase", None)
        async with undone(db, monkeypatch, **case) as patch:
            for target, attribute, value in patches:
                patch.setattr(target, attribute, value)
            claimed = await waking.service.store.claim(
                str(waking.id), claimant=waking.service.claimant
            )
            looks = iter(holds) if holds is not None else None
            caplog.clear()
            assert (
                await getattr(waking.service, step)(
                    {**claimed, **changes},
                    current=lambda: next(looks, False) if looks else True,
                )
                is False
            ), name
            row = await waking.operation()
            # INFO for a wait that ends by itself: that leaves the wake going.
            goes_on = row["phase"] in {"releasing", "waking"}
            said[name] = (row["reason"], refusal_log(caplog, waking.owner))
            expected[name] = (
                reason,
                [(logging.INFO if goes_on else logging.WARNING, reason)],
            )
            assert row["claimed_by"] is None and row["retry_after"] is not None, name
            if phase is not None:
                assert row["phase"] == phase, name
    assert said == expected


def answers(value):
    return AsyncMock(return_value=value)


@pytest.mark.asyncio
async def test_every_refusal_has_a_reason_while_a_job_wakes(db, monkeypatch, caplog):
    job = await waking_job(db, monkeypatch)
    service, owner = job.service, job.owner

    def operation(change):
        return f"UPDATE vm_idle_operations SET {change} WHERE id='{job.id}'"

    def vm(path, value):
        return in_vm("jobs", "context", owner, f"vm,{path}", value)

    ended = f"UPDATE jobs SET status='cancelled' WHERE id='{owner}'"
    long_ago = datetime.now(timezone.utc) - timedelta(minutes=11)
    asleep = (
        "phase='suspended',wake_id=NULL,wake_generation=NULL,wake_request_id=NULL,"
        "wake_requested={}"
    )
    lost = {"holds": [], "phase": "waking"}

    async def check(cases):
        await held_steps(db, monkeypatch, caplog, job, "_wake", cases)

    await check(
        {
            "nobody asks": (
                "wake_not_requested",
                {"sql": operation(asleep.format("false")), "phase": "suspended"},
            ),
            "no name for the wake": (
                "wake_identity_missing",
                {"operation": {"wake_id": None}},
            ),
            "another disk": (
                "wake_source_changed",
                {"sql": vm("rootdisk_pvc_uid", str(uuid4())), "phase": "wake_held"},
            ),
            "another process has it": ("claim_lost", lost),
            "the start is refused": (
                "wake_creation_refused",
                {
                    "patch": [(service.provisioner, "create_vm", answers(False))],
                    "phase": "wake_held",
                },
            ),
        }
    )

    source = await job.ask_for_vm()

    def creation(change):
        return (
            f"UPDATE vm_creation_retries SET {change} "
            f"WHERE request_id='{source['request_id']}'"
        )

    await check(
        {
            "on its way": ("vm_start_pending", {"phase": "waking"}),
            "no free machine": (
                "resource_reservation_unavailable",
                {"sql": creation("reason='resource_wait'"), "phase": "waking"},
            ),
            "its creation stopped": (
                "restore_failed",
                {"sql": creation("state='attention'"), "phase": "wake_held"},
            ),
            "its disk is gone": (
                "disk_missing",
                {
                    "sql": creation("state='attention',reason='retained_disk_changed'"),
                    "phase": "wake_held",
                },
            ),
            "its volume is gone": (
                "disk_unusable",
                {
                    "sql": creation("state='attention',reason='disk_unusable'"),
                    "phase": "wake_held",
                },
            ),
            "its disk went at the last moment": (
                "disk_missing",
                {
                    "sql": [
                        creation(
                            "state='attention',reason='vm_creation_retry_blocked'"
                        ),
                        "INSERT INTO vm_creation_effects(effect_nonce,request_id,"
                        "effect_number,effect_kind,carrier_uid,carrier_namespace,"
                        "carrier_intent,state,evidence,resolved_at) VALUES("
                        f"gen_random_uuid(),'{source['request_id']}',99,'vm',"
                        "gen_random_uuid(),'workers','{}','rejected',"
                        '\'{"outcome":"not_attempted",'
                        '"reason":"retained_disk_changed"}\',now())',
                    ],
                    "phase": "wake_held",
                },
            ),
            "no controller": (
                "start_timed_out",
                {
                    "sql": creation(
                        "state='attention',reason='controller_unavailable'"
                    ),
                    "phase": "waking",
                },
            ),
            "ended without a controller": (
                "owner_ended",
                {
                    "sql": [
                        creation("state='attention',reason='controller_unavailable'"),
                        ended,
                    ]
                },
            ),
        }
    )

    await job.grant(source, seconds_ago=901)
    recycle = "recycle_provisioning_vm"
    cleaned = [vm("status", "deleted")]
    await check(
        {
            "ended meanwhile": (
                "owner_ended",
                {
                    "sql": ended,
                    "patch": [(lifecycle, recycle, answers("retry_pending"))],
                    "phase": "waking",
                },
            ),
            "another process has it": ("claim_lost", lost),
            "its launcher does not run": (
                "start_timed_out",
                {
                    "sql": "UPDATE vm_resource_reservations SET state='reserved',"
                    "vm_uid=NULL,vmi_uid=NULL,launcher_uid=NULL "
                    "WHERE state='active'",
                    "phase": "wake_held",
                },
            ),
            "ready after all": (
                "start_timed_out",
                {
                    "patch": [
                        (
                            db,
                            "merge_vm_context_if_provision_generation",
                            answers(False),
                        )
                    ],
                    "phase": "waking",
                },
            ),
            "the clean-up has a pause": (
                "start_timed_out",
                {
                    "sql": [
                        vm("retirement_cleanup_pending", True),
                        vm("retirement_retry_after", 32503680000),
                    ],
                    "phase": "waking",
                },
            ),
            "the clean-up goes on": (
                "start_timed_out",
                {
                    "patch": [(lifecycle, recycle, answers("retry_pending"))],
                    "phase": "waking",
                },
            ),
            "another machine under its name": (
                "wake_identity_changed",
                {
                    "patch": [(lifecycle, recycle, answers("identity_superseded"))],
                    "phase": "wake_held",
                },
            ),
            "nothing to go back to": (
                "wake_source_changed",
                {
                    "sql": cleaned
                    + [in_vm("jobs", "context", owner, "last_vm,vm_uid", str(uuid4()))],
                    "phase": "wake_held",
                },
            ),
        }
    )

    await job.made_ago(0)
    assert await job.ready()
    attested = await service.provisioner.attest_workspace_runtime(owner)
    other = SimpleNamespace(**{**vars(attested), "vmi_uid": str(uuid4())})
    await check(
        {
            "another machine answers": (
                "wake_identity_changed",
                {
                    "patch": [
                        (
                            service.provisioner,
                            "attest_workspace_runtime",
                            answers(other),
                        )
                    ]
                },
            ),
            "another process has it": ("claim_lost", lost),
            "its record changed at the last moment": (
                "wake_not_accepted",
                {"patch": [(service.store, "mark_wake_ready", answers(False))]},
            ),
        }
    )

    assert await job.tick() == 1
    await check(
        {
            "another wake has the VM": (
                "wake_not_finished",
                {
                    "sql": vm("idle_wake_operation_id", str(uuid4())),
                    "phase": "waking",
                },
            ),
            "not finished for long": (
                "wake_not_finished",
                {
                    "sql": vm("idle_wake_operation_id", str(uuid4())),
                    "operation": {"wake_ready_at": long_ago},
                    "phase": "wake_held",
                },
            ),
            "the approval changed": (
                "phase_approval_source_changed",
                {"sql": in_vm("jobs", "context", owner, "_vm_idle_phase_approval", {})},
            ),
        }
    )
    await job.tick()
    assert (await job.operation())["phase"] == "ready"


@pytest.mark.asyncio
async def test_every_refusal_has_a_reason_while_a_session_falls_asleep(
    session_db,  # noqa: F811
    monkeypatch,
    caplog,
):
    db = session_db
    session = await releasing_session(db, monkeypatch)
    service = session.service
    actuator = SimpleNamespace(
        recover_captured_process_zero=answers(True),
        stop_captured_retirement_agent=answers(None),
        wait_for_captured_agent_pod_retired=answers("exact_absent"),
    )

    def funnel(*states):
        return SimpleNamespace(
            end_thread_flow=AsyncMock(
                side_effect=[{"status": state} for state in states]
            ),
            dependencies=SimpleNamespace(pinned_retirement=actuator),
        )

    row = dict(await db.get_thread(str(session.owner)))
    settled = {**row, "status": "suspended"}

    def reads(*rows):
        return (db, "get_thread", AsyncMock(side_effect=rows))

    def flow(*states):
        return (service, "thread_retirement", funnel(*states))

    def disk(answer):
        return (service.provisioner, "vm_takes_its_disk", answers(answer))

    async def attest_nothing(_operation):
        return None

    async def attest(_operation):
        return session.stopped()

    service.provisioner.attest_vm_idle_stop = attest
    pod = json.loads(session.admitted["thread_agent_pod_identity"])
    bare_pod = json.dumps({**pod, "protection_protocol": "none"})
    lost = "claim_lost"
    cases = {
        "nobody can end it": ("session_retirement_unavailable", {}),
        "another process has it": (lost, {"patch": [flow()], "holds": []}),
        "deleted": ("owner_missing", {"patch": [flow(), reads(None)]}),
        "another end": (
            "owner_changed",
            {"patch": [flow(), reads({**row, "runtime_retirement_token": None})]},
        ),
        # Asked before the first stop: the agent goes on too.
        "the disk goes with the VM": (
            "disk_goes_with_vm",
            {"patch": [flow(), disk(True)]},
        ),
        "nobody says where the disk stays": (
            "disk_unconfirmed",
            {"patch": [flow(), disk(None)]},
        ),
        "nobody says it for long": (
            "disk_unconfirmed",
            {
                "patch": [flow(), disk(None)],
                "operation": {
                    "admitted_at": datetime.now(timezone.utc) - timedelta(minutes=11)
                },
            },
        ),
        "lost after the first try": (
            lost,
            {"patch": [flow("ending")], "holds": [True]},
        ),
        "the VM still runs": (
            "process_zero_unproven",
            {
                "patch": [
                    flow("ending"),
                    (actuator, "recover_captured_process_zero", answers(False)),
                ]
            },
        ),
        "lost after the stop": (
            lost,
            {"patch": [flow("ending")], "holds": [True, True]},
        ),
        "deleted after the stop": (
            "owner_missing",
            {"patch": [flow("ending"), reads(row, None)]},
        ),
        "not settled": (
            "retirement_unsettled",
            {"patch": [flow("ending", "ending")]},
        ),
        "lost once settled": (
            lost,
            {"patch": [flow(), reads(settled)], "holds": [True]},
        ),
        "an agent nobody protects": (
            "agent_pod_unprotected",
            {
                "patch": [flow(), reads(settled)],
                "operation": {"thread_agent_pod_identity": bare_pod},
            },
        ),
        "lost after the agent's stop": (
            lost,
            {"patch": [flow(), reads(settled)], "holds": [True, True]},
        ),
        "the agent still runs": (
            "pinned_agent_stop_unproven",
            {
                "patch": [
                    flow(),
                    reads(settled),
                    (
                        actuator,
                        "wait_for_captured_agent_pod_retired",
                        answers("exact_live"),
                    ),
                ]
            },
        ),
        "another receipt": (
            "pinned_agent_stop_receipt_changed",
            {
                "patch": [
                    flow(),
                    reads(settled),
                    (VMIdleLifecycleStore, "record_thread_agent_stop", answers(False)),
                ]
            },
        ),
        "no proof of the stop": (
            "physical_stop_unproven",
            {
                "patch": [
                    flow(),
                    reads(settled),
                    (VMIdleLifecycleStore, "record_thread_agent_stop", answers(True)),
                    (service.provisioner, "attest_vm_idle_stop", attest_nothing),
                ]
            },
        ),
        "no proof of the stop for long": (
            "physical_stop_unproven",
            {
                "patch": [
                    flow(),
                    reads(settled),
                    (VMIdleLifecycleStore, "record_thread_agent_stop", answers(True)),
                    (service.provisioner, "attest_vm_idle_stop", attest_nothing),
                ],
                "operation": {
                    "admitted_at": datetime.now(timezone.utc) - timedelta(minutes=11)
                },
            },
        ),
        "the proof is refused": (
            "release_not_accepted",
            {
                "patch": [
                    flow(),
                    reads(settled),
                    (VMIdleLifecycleStore, "record_thread_agent_stop", answers(True)),
                ]
            },
        ),
    }
    for name, (reason, case) in cases.items():
        goes_on = reason == lost or name in {
            "no proof of the stop",
            "nobody says where the disk stays",
        }
        case["phase"] = "releasing" if goes_on else "release_held"
    await held_steps(db, monkeypatch, caplog, session, "_release_thread", cases)


@pytest.mark.asyncio
async def test_every_refusal_has_a_reason_while_a_session_wakes(
    session_db,  # noqa: F811
    monkeypatch,
    caplog,
):
    db = session_db
    session = await (await releasing_session(db, monkeypatch)).fall_asleep()
    service, store = session.service, session.service.store
    owner, prepare = str(session.owner), "thread_prepare"

    async def check(cases):
        await held_steps(db, monkeypatch, caplog, session, "_wake_thread", cases)

    def thread(change):
        return f"UPDATE threads SET {change} WHERE id='{owner}'"

    def reads(value):
        return (db, "get_thread", answers(value))

    restore = service.thread_workspace_suspension.restore_thread_workspace

    async def answer_lost(*args, **kwargs):
        assert await restore(*args, **kwargs)
        return False

    lost = {"holds": [], "phase": "waking"}
    requested = (
        f"UPDATE vm_idle_operations SET wake_requested=true WHERE id='{session.id}'"
    )
    await check(
        {
            "nobody asks": ("wake_not_requested", {"phase": "suspended"}),
            "ended while asleep": (
                "wake_source_changed",
                {"sql": [requested, thread("status='ended'")]},
            ),
        }
    )

    assert await store.request_thread_wake(owner, execution_requested=True)
    row = dict(await db.get_thread(owner))
    await check(
        {
            "ended": (
                "owner_ended",
                {
                    "operation": {
                        "thread_terminal_intent_at": datetime.now(timezone.utc)
                    }
                },
            ),
            "another process has it": ("claim_lost", lost),
            "no name for the wake": (
                "wake_identity_missing",
                {"operation": {"wake_id": None}},
            ),
            "deleted": ("owner_missing", {"patch": [reads(None)]}),
            "opened": ("owner_changed", {"sql": thread("status='active'")}),
            "another disk": (
                "wake_source_changed",
                {
                    "sql": in_vm(
                        "threads",
                        "metadata",
                        owner,
                        "vm,rootdisk_pvc_uid",
                        str(uuid4()),
                    )
                },
            ),
            "nobody can start it": (
                "session_restore_unavailable",
                {"patch": [(service, "thread_workspace_suspension", None)]},
            ),
            "the start is refused": (
                "wake_creation_refused",
                {
                    "patch": [
                        (
                            service,
                            "thread_workspace_suspension",
                            SimpleNamespace(restore_thread_workspace=answers(False)),
                        )
                    ],
                    "phase": "wake_held",
                },
            ),
            "the answer of the start is lost": (
                "vm_start_pending",
                {
                    "patch": [
                        (
                            service,
                            "thread_workspace_suspension",
                            SimpleNamespace(restore_thread_workspace=answer_lost),
                        )
                    ],
                    "phase": "waking",
                },
            ),
        }
    )

    assert await session.tick() == 1
    creation = (
        "UPDATE vm_creation_retries SET {} "
        f"WHERE thread_wake_operation_id='{session.id}'"
    )
    unmade = "resolved_at=NULL,observed_vm_uid=NULL,observed_pvc_uid=NULL,"
    await check(
        {
            "on its way": ("vm_start_pending", {"phase": "waking"}),
            "no free machine": (
                "resource_reservation_unavailable",
                {
                    "sql": creation.format(
                        unmade + "state='queued',reason='resource_unavailable'"
                    ),
                    "phase": "waking",
                },
            ),
            "its creation stopped": (
                "restore_failed",
                {
                    "sql": creation.format(unmade + "state='attention'"),
                    "phase": "wake_held",
                },
            ),
            "its disk is gone": (
                "disk_missing",
                {
                    "sql": creation.format(
                        unmade + "state='attention',reason='retained_disk_changed'"
                    ),
                    "phase": "wake_held",
                },
            ),
            "its volume is gone": (
                "disk_unusable",
                {
                    "sql": creation.format(
                        unmade + "state='attention',reason='disk_unusable'"
                    ),
                    "phase": "wake_held",
                },
            ),
            "no controller": (
                "start_timed_out",
                {
                    "sql": creation.format(
                        unmade + "state='attention',reason='controller_unavailable'"
                    ),
                    "phase": "waking",
                },
            ),
            "too late": (
                "start_timed_out",
                {
                    "sql": creation.format(
                        "resolved_at=clock_timestamp()-interval '901 seconds'"
                    ),
                    "phase": "wake_held",
                },
            ),
        }
    )

    assert await session.ready()
    attested = await service.provisioner.attest_workspace_runtime(owner)
    other = SimpleNamespace(**{**vars(attested), "vmi_uid": str(uuid4())})
    await check(
        {
            "another machine answers": (
                "wake_identity_changed",
                {
                    "patch": [
                        (
                            service.provisioner,
                            "attest_workspace_runtime",
                            answers(other),
                        )
                    ]
                },
            ),
            "lost at the end": ("claim_lost", {"holds": [True]}),
            "another wait": (
                "wake_not_accepted",
                {"sql": thread("workspace_idle_episode=NULL")},
            ),
        }
    )

    assert await session.tick() == 1
    created = {**row, "status": "created"}
    await check(
        {
            "deleted": ("owner_missing", {"patch": [reads(None)]}),
            "ended after ready": (
                "owner_changed",
                {"patch": [reads({"status": "ended"})]},
            ),
            "opened by another agent": (
                "wake_not_finished",
                {"patch": [reads({**row, "status": "active"})]},
            ),
            "only an access": (
                "wake_not_finished",
                {
                    "operation": {"wake_execution_requested": False},
                    "patch": [
                        (VMIdleLifecycleStore, "finish_thread_wake", answers(False))
                    ],
                },
            ),
            "nobody can open it": (
                "session_prepare_unavailable",
                {"patch": [reads(created)]},
            ),
            "lost before the agent": (
                "claim_lost",
                {
                    "patch": [reads(created), (service, prepare, answers(True))],
                    "holds": [True],
                },
            ),
            "the agent starts": (
                "fresh_agent_prepare_pending",
                {
                    "patch": [reads(created), (service, prepare, answers(False))],
                    "phase": "waking",
                },
            ),
            "the agent starts for long": (
                "fresh_agent_prepare_pending",
                {
                    "patch": [reads(created), (service, prepare, answers(False))],
                    "operation": {
                        "wake_ready_at": datetime.now(timezone.utc)
                        - timedelta(minutes=11)
                    },
                    "phase": "wake_held",
                },
            ),
            "lost after the agent": (
                "claim_lost",
                {
                    "patch": [reads(created), (service, prepare, answers(True))],
                    "holds": [True, True],
                },
            ),
            "the agent is not accepted": (
                "wake_not_finished",
                {
                    "patch": [
                        reads(created),
                        (service, prepare, answers(True)),
                        (VMIdleLifecycleStore, "finish_thread_wake", answers(False)),
                    ]
                },
            ),
        }
    )


@pytest.mark.asyncio
async def test_every_refusal_has_a_reason_when_owners_are_looked_for(
    db, monkeypatch, caplog
):
    _, retry, _, _, identity = await charged_idle_wait(db, monkeypatch)
    owner, stranger = str(retry["job_id"]), str(uuid4())
    caplog.set_level(logging.DEBUG, logger=LIFECYCLE)
    captured = SimpleNamespace(
        provision_generation=identity["generation"],
        vm_uid=identity["vm_uid"],
        rootdisk_pvc_uid=identity["pvc_uid"],
    )
    attested = SimpleNamespace(
        workspace_generation=identity["generation"],
        vm_uid=identity["vm_uid"],
        vmi_uid=identity["vmi_uid"],
        launcher_pod_uid=identity["launcher_uid"],
        rootdisk_pvc_uid=identity["pvc_uid"],
    )
    pause = json.loads(
        await db.fetchval(
            "SELECT workspace_idle_episode FROM jobs WHERE id=$1", UUID(owner)
        )
    )
    thread = {
        "workspace_idle_episode": {**pause, "wait_kind": "natural_pause"},
        "workspace_idle_revision": 1,
    }
    cases = {
        "off": (None, "job", {"env": {"WORKSPACE_IDLE_RELEASE_ENABLED": "false"}}),
        "no controller": (
            "idle_release_unavailable",
            "all",
            {"provisioner": {"lifecycle_available": False}},
        ),
        "a deleted job": ("owner_missing", "job", {"jobs": [stranger]}),
        "a job that goes on": (
            "not_human_wait",
            "job",
            {
                "sql": "UPDATE jobs SET workspace_idle_episode=NULL",
                "jobs": [owner],
            },
        ),
        "a job with another machine": (
            "capture_identity_changed",
            "job",
            {"jobs": [owner], "attested": {"vm_uid": str(uuid4())}},
        ),
        "a deleted session": ("owner_missing", "thread", {"thread": None}),
        "a session that goes on": (
            "not_human_wait",
            "thread",
            {"thread": {"workspace_idle_episode": None, "workspace_idle_revision": 0}},
        ),
        "a session with another machine": (
            "capture_identity_changed",
            "thread",
            {"thread": thread, "attested": {"launcher_pod_uid": None}},
        ),
        "a session in a turn": ("turn_in_flight", "thread", {"thread": thread}),
        "a job whose disk goes with the VM": (
            "disk_goes_with_vm",
            "job",
            {"jobs": [owner], "provisioner": {"vm_takes_its_disk": answers(True)}},
        ),
        "a job of whose disk nobody says it": (
            "disk_unconfirmed",
            "job",
            {"jobs": [owner], "provisioner": {"vm_takes_its_disk": answers(None)}},
        ),
        "a session whose disk goes with the VM": (
            "disk_goes_with_vm",
            "thread",
            {"thread": thread, "provisioner": {"vm_takes_its_disk": answers(True)}},
        ),
        "a session of whose disk nobody says it": (
            "disk_unconfirmed",
            "thread",
            {"thread": thread, "provisioner": {"vm_takes_its_disk": answers(None)}},
        ),
    }
    for name, (reason, kind, case) in cases.items():
        async with undone(db, monkeypatch, case.get("sql", ())) as patch:
            for key, value in case.get("env", {}).items():
                patch.setenv(key, value)
            service = VMIdleLifecycleService(
                db,
                SimpleNamespace(
                    **{
                        "mode": "same-cluster",
                        "lifecycle_available": True,
                        "capture_vm_teardown_identity": answers(captured),
                        "attest_workspace_runtime": answers(
                            SimpleNamespace(
                                **{**vars(attested), **case.get("attested", {})}
                            )
                        ),
                        "vm_takes_its_disk": answers(False),
                        **case.get("provisioner", {}),
                    }
                ),
                None,
                thread_retirement=SimpleNamespace(thread_turn_in_flight=answers(True)),
            )
            service.store.due_job_ids = answers(case.get("jobs", []))
            service.store.due_thread_ids = answers(
                [stranger] if "thread" in case else []
            )
            patch.setattr(db, "get_thread", answers(case.get("thread")))
            caplog.clear()
            for _ in range(2):
                assert await service.nominate() == 0
            said = [
                (record.levelno, record.getMessage())
                for record in caplog.records
                if record.name == LIFECYCLE
            ]
            about = {
                "all": "all VMs",
                "job": f"job {(case.get('jobs') or [''])[0]}",
                "thread": f"thread {stranger}",
            }[kind]
            # Waiting does not help a VM that owns its disk.
            level = logging.WARNING if reason == "disk_goes_with_vm" else logging.INFO
            assert said == (
                [(level, f"VM idle release held for {about}: {reason}")]
                if reason
                else []
            ), name


def test_no_step_ends_without_a_word():
    """Also the returns that no arrangement above can reach."""
    silent = {}
    for node in ast.walk(ast.parse(Path(lifecycle.__file__).read_text())):
        if isinstance(node, ast.AsyncFunctionDef) and node.name in {
            "_wake",
            "_wake_thread",
            "_wait_for_thread_vm",
            "_finish_thread_wake",
            "_give_back",
            "_release_thread",
            "admit_release",
            "admit_thread_release",
        }:
            silent[node.name] = [
                step.lineno
                for step in ast.walk(node)
                if isinstance(step, ast.Return)
                and (step.value is None or isinstance(step.value, ast.Constant))
                and getattr(step.value, "value", None) is not True
            ]
    # Not due yet is no refusal: the two admissions say nothing about it.
    assert {name: len(lines) for name, lines in silent.items()} == {
        "_wake": 0,
        "_wake_thread": 0,
        "_wait_for_thread_vm": 0,
        "_finish_thread_wake": 0,
        "_give_back": 0,
        "_release_thread": 0,
        "admit_release": 1,
        "admit_thread_release": 1,
    }
