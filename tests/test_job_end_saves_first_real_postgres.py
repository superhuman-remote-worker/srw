"""The end of a Job on a VM saves the files first, and purges only a saved disk.

Both ways to end it: the archive route (``archive``) and the workspace teardown
of a completion command (``s36``). On real PostgreSQL with the real recovery
store, provisioner, finalizer and minute pass. The VM controller, SSH and the
snapshot store are faked.
"""
# ruff: noqa: F811 -- imported pytest fixtures and their parameter names

from __future__ import annotations

import json
import logging
import time
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import UUID, uuid4

import pytest
from fastapi import HTTPException

from orchestrator.database import postgres
from orchestrator.services import job_vm_final_save
from orchestrator.services import vm_provisioner as vm_provisioner_module
from orchestrator.services.completion_effects import (
    CompletionEffectDependencies,
    run_completion_workspace_teardown,
)
from orchestrator.services.completion_finalizer import CompletionFinalizer
from orchestrator.services.vm_provisioner import STOP_WITHOUT_GUEST_SETTLE_S
from orchestrator.services.vm_workspace_recovery_store import (
    VMWorkspaceRecoveryStore,
)
from tests.test_job_vm_final_save_real_postgres import (
    _all_admissions,
    _archive,
    _context,
    _controls,
    _delete_by_person,
    _ended_job,
    _lease,
    _save,
    _start,
    _ticks,
)
from tests.test_vm_lifecycle_cleanup_real_postgres import (
    COMMANDS,
    ControllerFake,
    _resume_ended,
    _run_again,
    _set_status,
    _set_vm,
    _time_passes,
    _vm,
    _schema_applied,  # noqa: F401
    controller_settings,  # noqa: F401
    db,  # noqa: F401
    pg_dsn,  # noqa: F401
    postgres_db_fixture,  # noqa: F401
    profiled_idle_image_policy,  # noqa: F401
)

RELEASE = "job_terminal_vm_release"
ROUTES = pytest.mark.parametrize("route", ["archive", "s36"])


class Killed(BaseException):
    """The orchestrator dies here."""


class Containers:
    """The container an upgraded Job began in. Its archive has the VM's name."""

    is_available = True

    def __init__(self, db):
        self.db = db
        self.works = True
        self.saves = True
        self.released: list[bool | str] = []

    async def replay_terminal_workspace_cleanup(self, *_args, **_kwargs):
        return None

    async def capture_terminal_workspace_identity(self, _owner):
        return SimpleNamespace(
            pod_uid="pod-1",
            pvc_uid=str(uuid4()),
            service_uid=None,
            pod_ip="10.42.0.7",
            ssh_host_key_fingerprint="SHA256:container",
            ssh_port=22,
        )

    async def classify_workspace_teardown_identity(self, *_args):
        return "retry_pending"

    async def workspace_still_runs(self, *_args, **_kwargs):
        return False

    async def release_workspace(
        self, owner, *, capture_snapshot=True, history_only=False, **_kwargs
    ):
        if not self.works or (history_only and not self.saves):
            return False
        self.released.append("history" if history_only else capture_snapshot)
        if capture_snapshot and not history_only:
            await self.db.merge_snapshot_context(
                str(owner.id),
                {
                    "status": "available",
                    "source_type": "k8s",
                    "phase_number": None,
                    "created_at": datetime.now(timezone.utc).isoformat(),
                },
            )
        await _unchecked(
            self.db,
            "UPDATE jobs SET context=jsonb_set(context,"
            "'{workspace_container,status}','\"deleted\"') WHERE id=$1",
            UUID(str(owner.id)),
        )
        return True


def _container_context(job):
    context = job.get("context") or {}
    if isinstance(context, str):
        context = json.loads(context)
    return context.get("workspace_container") or {}


def _archive_route(db, controller, containers=None):
    archive = _archive(db, controller)
    dependencies = archive.keywords["dependencies"]
    dependencies.get_container_context = _container_context
    dependencies.container_provisioner = containers
    return archive


async def _command(db, owner):
    """The report of a Job that has ended, accepted and not finalized yet."""
    status = await db.fetchval("SELECT status::text FROM jobs WHERE id=$1", owner)
    sequence = await db.fetchval(
        "UPDATE jobs SET completion_seq_hwm=COALESCE(completion_seq_hwm,0)+1 "
        "WHERE id=$1 RETURNING completion_seq_hwm",
        owner,
    )
    command = await db.fetchval(
        "INSERT INTO job_completion_commands(job_id,report_seq,client_report_id,payload,"
        "payload_digest,accepted_lease_token,origin,requested_by,state,deadline_at,"
        "code_version,accepted_job_status) VALUES($1,$2,$3,'{}'::jsonb,'digest',$2,"
        "'agent','test','pending',now()+interval '1 day','job-completion-v1',$4) "
        "RETURNING id",
        owner,
        sequence,
        uuid4(),
        status,
    )
    await db.execute(
        "INSERT INTO completion_effects(producer_kind,producer_id,scope_id,effect_name,"
        "effect_group,state,detail,completed_at) VALUES('job_completion',$1,$2,"
        "'main_status_write','job_disposition','done',$3::jsonb,now())",
        command,
        owner,
        json.dumps({"output": {"new_status": status}}),
    )
    return command


def _effects(db, controller, containers):
    archive = _archive_route(db, controller, containers)
    return CompletionEffectDependencies(
        store=db,
        container_provisioner=containers,
        vm_provisioner=controller,
        get_container_context=_container_context,
        get_vm_context=vm_provisioner_module._extract_vm_context,
        archive_and_cleanup_workspace=archive,
        s36_exact_absence_timeout_seconds=lambda: 30.0,
        logger=logging.getLogger(__name__),
        recovery_store=VMWorkspaceRecoveryStore(db),
    )


async def _finalize(db, owner, controller, command, containers=None):
    """The real finalizer, with nothing but the workspace teardown to do."""
    dependencies = _effects(db, controller, containers)

    async def workflow(runner):
        return await run_completion_workspace_teardown(
            str(owner), runner, dependencies=dependencies
        )

    return await CompletionFinalizer(db).finalize_command(
        str(command), callback=workflow
    )


async def _end(db, owner, controller, route, containers=None):
    """End the Job once. Returns what was done, or says that the save is due."""
    if route == "s36":
        command = await _command(db, owner)
        result = await _finalize(db, owner, controller, command, containers)
        assert result.state == "done"
        return result.outcome["actions"]
    try:
        return await _archive_route(db, controller, containers)(str(owner))
    except job_vm_final_save.JobVMSaveDue:
        return ["vm kept, save is due"]


async def _admissions(db, owner):
    """Every clean-up of the VM."""
    return [
        entry
        for entry in await _all_admissions(db, owner)
        if entry[0] != "terminal_checkpoint_prune"
    ]


async def _open_admissions(db, owner):
    return [entry for entry in await _admissions(db, owner) if entry[1] is None]


async def _to_stateless(db, owner):
    """The same Job on the shared pool. Its worker has reported and is gone."""
    await db.execute("UPDATE jobs SET execution_lane='stateless' WHERE id=$1", owner)
    await db.execute(
        "DELETE FROM run_queue WHERE unit_id=$1 AND unit_kind='worker_batch'", owner
    )
    await db.execute(
        "INSERT INTO run_queue(unit_id,unit_kind,state,lease_token) "
        "VALUES($1,'worker_batch','done',1)",
        owner,
    )


async def _unchecked(db, statement, *args):
    """A write that no trigger judges: the state a longer history leaves."""
    async with db.acquire() as conn, conn.transaction():
        await conn.execute("SET LOCAL session_replication_role=replica")
        await conn.execute(statement, *args)


async def _cancelled_child(db, owner):
    """A cancelled child Job with a VM of its own, whose Cancel is not settled.

    A cancelled Job without a parent keeps its disk under a rule of its own.
    """
    parent = await db.fetchval(
        "INSERT INTO jobs(description,status,execution_lane) "
        "VALUES('parent','completed','pinned') RETURNING id"
    )
    await _to_stateless(db, owner)
    await _unchecked(
        db,
        "UPDATE jobs SET parent_job_id=$2,context=context||"
        "'{\"_stateless_cancel_cleanup_pending\":true}' WHERE id=$1",
        owner,
        parent,
    )


async def _again(db, owner, controller, reconciler):
    """The next pass of whoever tries again: the reaper for a pinned Job, the
    minute pass for a stateless one."""
    lane = await db.fetchval("SELECT execution_lane FROM jobs WHERE id=$1", owner)
    if lane == "pinned":
        await _ticks(db, owner, reconciler, 1)
    else:
        await _minutes_pass(db, owner)
        await _controls(db, controller).reconcile_terminal_vm_cleanups()


async def _critic(db, owner):
    """A child that works in the VM of this Job, under a claim of its own."""
    return await db.fetchval(
        "INSERT INTO jobs(description,status,execution_lane,parent_job_id,context) "
        "VALUES('critic','processing','pinned',$1,$2::jsonb) RETURNING id",
        owner,
        json.dumps(
            {
                "inherits_parent_workspace": True,
                job_vm_final_save.WORKSPACE_DISPATCH_AUTHORITY_CONTEXT_KEY: {
                    "agent_id": "critic"
                },
            }
        ),
    )


async def _four_failed(db, owner, controller, store):
    """The next failed save of this end is the fifth."""
    store.works = False
    for _ in range(4):
        await _end(db, owner, controller, "archive")
        await _set_vm(db, owner, save_retry_at=0)
    assert store.saves == ["strict"] * 4


def _loud(caplog):
    """What the log says louder than INFO, or with a traceback."""
    return [
        record.getMessage()
        for record in caplog.records
        if record.name.startswith("orchestrator")
        and (record.levelno >= logging.WARNING or record.exc_info)
    ]


async def _minutes_pass(db, owner):
    """The pause after a failed save, and the two minutes after the end."""
    if "save_retry_at" in await _vm(db, owner):
        await _set_vm(db, owner, save_retry_at=0)
    await _long_ago(db, owner)


async def _long_ago(db, owner):
    await _unchecked(
        db, "UPDATE jobs SET updated_at=now()-interval '5 minutes' WHERE id=$1", owner
    )


# --- save first --------------------------------------------------------------


@pytest.mark.asyncio
@ROUTES
async def test_the_save_comes_before_the_admission(db, route):
    owner, _identity, controller = await _ended_job(db)
    _manager, _reconciler, store = _start(db, controller)

    async def while_it_saves():
        assert await _admissions(db, owner) == []

    async def when_it_deletes():
        assert store.saves == ["strict"]
        assert await _admissions(db, owner) == [(RELEASE, None)]

    store.during, controller.before_delete = while_it_saves, when_it_deletes

    assert await _end(db, owner, controller, route) == ["vm released"]

    assert store.saves == ["strict"]
    assert controller.deletes == [{"purge_disk": True}]
    assert not controller.disk_present
    assert await _admissions(db, owner) == [(RELEASE, "completed")]
    # Done once: a second end finds nothing to do.
    await _end(db, owner, controller, route)
    assert controller.deletes == [{"purge_disk": True}]
    assert store.saves == ["strict"]


@pytest.mark.asyncio
@ROUTES
@pytest.mark.parametrize("fails", ["false", "raises", "store_down"])
async def test_a_failed_save_opens_no_admission(db, fails, route):
    owner, _identity, controller = await _ended_job(db, "failed")
    _manager, _reconciler, store = _start(db, controller)
    store.works = False
    if fails == "raises":
        store.strict = OSError("connection lost")
    if fails == "store_down":
        store.is_available, store.needs_reprobe = False, True

    assert await _end(db, owner, controller, route) == ["vm kept, save is due"]

    assert store.saves == ["strict"]
    assert controller.vm_present and controller.disk_present
    assert controller.deletes == []
    assert await _admissions(db, owner) == []
    assert (await db.get_job(str(owner)))["status"] == "failed"
    vm = await _vm(db, owner)
    assert (vm["status"], vm["snapshot_attempts"]) == ("ready", 1)
    # Asked again before the pause is over, it does not save.
    assert await _end(db, owner, controller, route) == ["vm kept, save is due"]
    assert store.saves == ["strict"]
    # Resume is free, and the Job works on in the same VM.
    await _resume_ended(db, owner, "failed")
    await _run_again(db, owner)


@pytest.mark.asyncio
async def test_the_command_is_done_when_the_save_is_due(db):
    from orchestrator.services.job_completion_commands import (
        accept_completion_command,
    )

    owner, _identity, controller = await _ended_job(db, "failed")
    _manager, _reconciler, store = _start(db, controller)
    store.works = False
    command = await _command(db, owner)

    result = await _finalize(db, owner, controller, command)

    assert (result.state, result.disposition) == ("done", "done")
    assert controller.vm_present and controller.disk_present
    row = await db.fetchrow(
        "SELECT state,attempts,error_code FROM job_completion_commands WHERE id=$1",
        command,
    )
    assert (row["state"], row["error_code"]) == ("done", None)
    assert (
        await db.fetchval(
            "SELECT state FROM completion_effects WHERE producer_id=$1 "
            "AND effect_name='workspace_archive_teardown'",
            command,
        )
        == "done"
    )
    # The Job goes on, and its next report is accepted.
    await _resume_ended(db, owner, "failed")
    await _run_again(db, owner)
    agent = await db.fetchval("SELECT assigned_agent_id FROM jobs WHERE id=$1", owner)
    accepted = await accept_completion_command(
        db,
        job_id=str(owner),
        payload={"should_stop": True, "goal_achieved": True},
        lease_token=None,
        agent_id=str(agent),
        client_report_id=str(uuid4()),
        requested_by="test",
    )
    assert accepted.command_id != str(command)


@pytest.mark.asyncio
@ROUTES
async def test_a_job_that_was_never_claimed_needs_no_save(db, route):
    """As before: there is nothing in its VM."""
    owner, _identity, controller = await _ended_job(db)
    _manager, _reconciler, store = _start(db, controller)
    await db.execute(
        "UPDATE jobs SET context=context-$2::text WHERE id=$1",
        owner,
        job_vm_final_save.WORKSPACE_DISPATCH_AUTHORITY_CONTEXT_KEY,
    )

    assert await _end(db, owner, controller, route) == ["vm released"]

    assert store.saves == []
    assert controller.deletes == [{"purge_disk": True}]


@pytest.mark.asyncio
@ROUTES
async def test_without_a_store_the_end_goes_as_before(db, route):
    owner, _identity, controller = await _ended_job(db)
    controller.connect(db)

    assert await _end(db, owner, controller, route) == ["vm released"]

    assert controller.deletes == [{"purge_disk": True}]


# --- who tries again ---------------------------------------------------------


@pytest.mark.asyncio
@pytest.mark.parametrize("cut_off", ["save_failed", "never_tried"])
async def test_the_minute_pass_saves_a_stateless_job_later(db, cut_off):
    owner, _identity, controller = await _ended_job(db)
    await _to_stateless(db, owner)
    _manager, _reconciler, store = _start(db, controller)
    if cut_off == "save_failed":
        store.works = False
        assert await _end(db, owner, controller, "archive") == ["vm kept, save is due"]
        store.works = True
    background = _controls(db, controller).reconcile_terminal_vm_cleanups

    # Not while the end itself may still be at work.
    assert await background() == 0
    assert controller.deletes == []
    await _minutes_pass(db, owner)
    assert await background() == 1

    assert controller.deletes == [{"purge_disk": True}]
    assert await _admissions(db, owner) == [(RELEASE, "completed")]
    await _minutes_pass(db, owner)
    assert await background() == 0


@pytest.mark.asyncio
@pytest.mark.parametrize("busy", ["worker", "command", "pinned"])
async def test_the_minute_pass_leaves_a_job_whose_end_is_not_done(db, busy):
    owner, _identity, controller = await _ended_job(db)
    if busy != "pinned":
        await _to_stateless(db, owner)
    _start(db, controller)
    if busy == "worker":
        await db.execute(
            "UPDATE run_queue SET state='leased',leased_by='pod-1',"
            "leased_until=now()+interval '1 minute' WHERE unit_id=$1",
            owner,
        )
    if busy == "command":
        await _command(db, owner)
    await _minutes_pass(db, owner)

    assert await _controls(db, controller).reconcile_terminal_vm_cleanups() == 0

    assert controller.vm_present


@pytest.mark.asyncio
async def test_a_paused_job_is_not_offered(db):
    """It would take one of the four places of the pass."""
    owner, _identity, controller = await _ended_job(db)
    await _to_stateless(db, owner)
    _manager, _reconciler, store = _start(db, controller)
    store.works = False
    await _end(db, owner, controller, "archive")
    retry_at = (await _vm(db, owner))["save_retry_at"]
    assert retry_at > time.time()
    await _minutes_pass(db, owner)
    assert [str(owner)] == [
        job["id"] for job in await db.list_terminal_vm_cleanup_jobs()
    ]

    await _set_vm(db, owner, save_retry_at=retry_at)
    # Writing the record counts as a change of the Job, and hides it too.
    await _long_ago(db, owner)

    assert await db.list_terminal_vm_cleanup_jobs() == []


@pytest.mark.asyncio
@pytest.mark.parametrize("lane", ["stateless", "pinned"])
async def test_a_save_that_the_store_does_not_have_is_a_failed_try(db, lane):
    owner, _identity, controller = await _ended_job(db)
    if lane == "stateless":
        await _to_stateless(db, owner)
    _manager, reconciler, store = _start(db, controller)
    store.stored = False

    await _again(db, owner, controller, reconciler)
    vm = await _vm(db, owner)
    assert (vm["snapshot_attempts"], vm["save_under_way"]) == (1, None)
    assert vm["save_retry_at"] > time.time()
    assert not vm.get(job_vm_final_save.FINAL_SAVE_KEY)
    # No other try before that.
    await reconciler.tick()
    assert store.saves == ["strict"]

    for _ in range(8):
        await _again(db, owner, controller, reconciler)

    assert store.saves == ["strict"] * 5
    assert controller.deletes == [{"purge_disk": False}] and controller.disk_present
    assert (await _vm(db, owner))["rootdisk"] == "kept"


@pytest.mark.asyncio
@pytest.mark.parametrize("lane", ["stateless", "pinned"])
async def test_a_save_counts_as_a_try_until_the_store_confirms_it(db, lane):
    owner, _identity, controller = await _ended_job(db)
    if lane == "stateless":
        await _to_stateless(db, owner)
    _manager, reconciler, store = _start(db, controller)
    store.stored = ConnectionError()

    for _ in range(6):
        await _again(db, owner, controller, reconciler)
    assert store.saves == ["strict"] and controller.deletes == []
    vm = await _vm(db, owner)
    assert vm["snapshot_attempts"] == 1
    assert not vm.get("save_retry_at") and not vm.get("save_under_way")
    store.stored = True
    for _ in range(2):
        await _again(db, owner, controller, reconciler)

    assert store.saves == ["strict"]
    assert controller.deletes == [{"purge_disk": True}]
    assert not (await _vm(db, owner)).get("snapshot_attempts")


@pytest.mark.asyncio
@pytest.mark.parametrize("lane", ["stateless", "pinned"])
async def test_a_store_that_answers_late_and_no_ends_the_tries_too(db, lane):
    """No answer after each save, and before the purge it does not have it."""
    owner, _identity, controller = await _ended_job(db)
    if lane == "stateless":
        await _to_stateless(db, owner)
    _manager, reconciler, store = _start(db, controller)
    asked_after = 0

    async def answer(_owner_id, *, size):
        nonlocal asked_after
        if asked_after < len(store.saves):
            asked_after = len(store.saves)
            raise ConnectionError
        return False

    store.snapshot_is_stored = answer

    for _ in range(24):
        await _again(db, owner, controller, reconciler)

    assert store.saves == ["strict"] * 5
    assert controller.deletes == [{"purge_disk": False}] and controller.disk_present
    assert (await _vm(db, owner))["rootdisk"] == "kept"


@pytest.mark.asyncio
@pytest.mark.parametrize("lane", ["stateless", "pinned"])
async def test_a_copy_that_is_never_made_ends_the_tries_too(db, caplog, lane):
    """The store has each save, and never makes the copy that has to stay. After
    an hour that is a failed try, so the VM does not run for ever."""
    owner, _identity, controller = await _ended_job(db)
    if lane == "stateless":
        await _to_stateless(db, owner)
    _manager, reconciler, store = _start(db, controller)
    store.keeps = False

    with caplog.at_level(logging.INFO):
        for tries in range(1, 6):
            for _ in range(3):
                await _again(db, owner, controller, reconciler)
            assert store.saves == ["strict"] * tries and controller.deletes == []
            assert _loud(caplog) == []
            mark = (await _vm(db, owner))["final_save"]
            long_ago = {"began_at": time.time() - 3700}
            await _set_vm(db, owner, final_save=mark | long_ago)
        for _ in range(6):
            await _again(db, owner, controller, reconciler)

    assert store.saves == ["strict"] * 5
    assert controller.deletes == [{"purge_disk": False}] and controller.disk_present
    [named] = _loud(caplog)
    assert str(owner) in named


@pytest.mark.asyncio
@pytest.mark.parametrize("lane", ["stateless", "pinned"])
async def test_a_store_that_is_silent_for_an_hour_is_named_once(db, caplog, lane):
    owner, _identity, controller = await _ended_job(db)
    if lane == "stateless":
        await _to_stateless(db, owner)
    _manager, reconciler, store = _start(db, controller)
    store.stored = ConnectionError()

    with caplog.at_level(logging.INFO):
        for _ in range(3):
            await _again(db, owner, controller, reconciler)
        assert _loud(caplog) == []
        mark = (await _vm(db, owner))["final_save"]
        await _set_vm(db, owner, final_save=mark | {"began_at": time.time() - 3700})
        for _ in range(3):
            await _again(db, owner, controller, reconciler)

    [named] = _loud(caplog)
    assert str(owner) in named and "does not say" in named
    assert store.saves == ["strict"] and controller.deletes == []


@pytest.mark.asyncio
@pytest.mark.parametrize("raises", [False, True], ids=["false", "raises"])
@pytest.mark.parametrize("lane", ["stateless", "pinned"])
async def test_five_failed_tries_keep_the_disk(db, caplog, lane, raises):
    owner, _identity, controller = await _ended_job(db)
    if lane == "stateless":
        await _to_stateless(db, owner)
    _manager, reconciler, store = _start(db, controller)
    store.works = False
    if raises:
        store.strict = OSError("connection lost")

    with caplog.at_level(logging.INFO):
        assert await _end(db, owner, controller, "archive") == ["vm kept, save is due"]
        assert _loud(caplog) == []
        for tries in range(2, 9):
            await _again(db, owner, controller, reconciler)
            assert controller.vm_present or tries >= 5

    assert store.saves == ["strict"] * 5
    assert controller.deletes == [{"purge_disk": False}]
    assert controller.disk_present
    vm = await _vm(db, owner)
    assert (vm["status"], vm["rootdisk"]) == ("deleted", "kept")
    assert await _admissions(db, owner) == [(RELEASE, "completed")]
    [kept] = _loud(caplog)
    assert str(owner) in kept


@pytest.mark.asyncio
@ROUTES
@pytest.mark.parametrize("answer", ["takes_it", "unknown", "raises"])
async def test_a_disk_that_would_go_with_its_vm_keeps_the_vm(db, caplog, answer, route):
    owner, _identity, controller = await _ended_job(db)
    _manager, _reconciler, store = _start(db, controller)
    store.works = False
    if answer == "takes_it":
        controller.owns_disk = True
    elif answer == "unknown":
        controller.hides = {"rootdisk_outlives_vm"}
    else:
        controller.vm_takes_its_disk = AsyncMock(side_effect=RuntimeError("no route"))

    with caplog.at_level(logging.WARNING):
        for _ in range(8):
            assert await _end(db, owner, controller, route) == ["vm kept, save is due"]
            await _set_vm(db, owner, save_retry_at=0)

    assert controller.deletes == [] and controller.disk_present
    assert await _admissions(db, owner) == []
    # It is tried again, also after the fifth.
    assert store.saves == ["strict"] * 8
    [named] = _loud(caplog)
    assert str(owner) in named and "its files could not be saved" in named
    assert ("delete the Job to free the VM" in named) is (answer == "takes_it")

    # A save that succeeds later frees both.
    store.works = True
    assert await _end(db, owner, controller, route) == ["vm released"]
    assert not controller.disk_present


@pytest.mark.asyncio
async def test_the_reaper_does_not_save_while_the_end_does(db):
    owner, _identity, controller = await _ended_job(db)
    _manager, reconciler, store = _start(db, controller)

    async def another_replica():
        store.during = None
        await reconciler.tick()

    store.during = another_replica

    assert await _end(db, owner, controller, "archive") == ["vm released"]

    assert store.saves == ["strict"]


# --- an upgraded Job ---------------------------------------------------------


async def _upgraded(db):
    """A Job that began in a container and went on in a VM."""
    owner, _identity, controller = await _ended_job(db)
    await _unchecked(
        db,
        "UPDATE jobs SET context=jsonb_set(context,'{workspace_container}',"
        """'{"status":"ready","provisioner":"k8s"}') WHERE id=$1""",
        owner,
    )
    _manager, _reconciler, store = _start(db, controller)
    return owner, controller, store, Containers(db)


@pytest.mark.asyncio
@ROUTES
async def test_an_upgraded_job_ends_with_the_vm_archive(db, route):
    owner, controller, store, containers = await _upgraded(db)

    actions = await _end(db, owner, controller, route, containers)

    assert actions == ["k8s workspace released", "vm released"]
    assert containers.released == [True] and store.saves == ["strict"]
    assert not controller.disk_present
    assert (await _context(db, owner))["snapshot"]["source_type"] == "vm"


@pytest.mark.asyncio
@ROUTES
@pytest.mark.parametrize("failing", ["container", "vm"])
async def test_one_side_failing_leaves_the_other_done(db, failing, route):
    owner, controller, store, containers = await _upgraded(db)
    if failing == "container":
        containers.works = False
    else:
        controller.release_vm_captured = AsyncMock(side_effect=RuntimeError("no VM"))

    if route == "archive":
        with pytest.raises(RuntimeError):
            await _end(db, owner, controller, route, containers)
    else:
        command = await _command(db, owner)
        result = await _finalize(db, owner, controller, command, containers)
        assert result.state != "done"

    if failing == "vm":
        assert containers.released == [True]
        assert controller.disk_present
        return
    if route == "s36":
        # The clean-up of the container is open, and there is one per Job.
        assert controller.deletes == [] and store.saves == []
        containers.works = True
        await db.execute(
            "UPDATE job_completion_commands SET run_after=now() WHERE id=$1", command
        )
        await db.execute(
            "UPDATE completion_effects SET run_after=now() WHERE producer_id=$1",
            command,
        )
        result = await _finalize(db, owner, controller, command, containers)
        assert result.outcome["actions"] == ["k8s workspace released", "vm released"]
        assert (await _context(db, owner))["snapshot"]["source_type"] == "vm"
        return
    # The archive of the container will replace the one of the VM.
    assert controller.deletes == [{"purge_disk": False}] and controller.disk_present
    assert (await _vm(db, owner))["rootdisk"] == "kept"
    containers.works = True
    assert "k8s workspace released" in await _archive_route(db, controller, containers)(
        str(owner)
    )
    assert containers.released == [True]
    assert controller.disk_present
    assert store.saves in ([], ["strict"])


@pytest.mark.asyncio
async def test_the_container_does_not_replace_the_only_copy_of_the_vm(db):
    """The reaper freed the VM of a pinned Job before its container went."""
    owner, controller, store, containers = await _upgraded(db)
    _manager, reconciler, store = _start(db, controller)
    await _ticks(db, owner, reconciler, 1)
    assert store.saves == ["strict"] and not controller.disk_present

    assert await _end(db, owner, controller, "archive", containers) == [
        "k8s workspace released"
    ]

    # Its own files are still saved, beside that one.
    assert containers.released == ["history"]
    assert (await _context(db, owner))["snapshot"]["source_type"] == "vm"


@pytest.mark.asyncio
@pytest.mark.parametrize("by_person", [False, True])
async def test_only_a_persons_delete_gives_up_the_files_of_the_old_container(
    db, by_person
):
    owner, controller, _store, containers = await _upgraded(db)
    _manager, reconciler, _store = _start(db, controller)
    await _ticks(db, owner, reconciler, 1)
    containers.saves = False
    release = _archive_route(db, controller, containers)

    if by_person:
        assert await release(str(owner), by_person=True) == ["k8s workspace released"]
        assert containers.released == [False]
    else:
        with pytest.raises(RuntimeError):
            await release(str(owner))
        assert containers.released == []
    assert (await _context(db, owner))["snapshot"]["source_type"] == "vm"


@pytest.mark.asyncio
async def test_a_persons_delete_saves_a_container_that_has_no_other_archive(db):
    owner, controller, _store, containers = await _upgraded(db)

    await _archive_route(db, controller, containers)(str(owner), by_person=True)

    assert containers.released == [True]


@pytest.mark.asyncio
async def test_the_completion_command_does_not_replace_it_either(db):
    owner, controller, store, containers = await _upgraded(db)
    _manager, reconciler, store = _start(db, controller)
    await _ticks(db, owner, reconciler, 1)
    containers.works = False
    command = await _command(db, owner)

    # The container stays while its files cannot be saved.
    assert (await _finalize(db, owner, controller, command, containers)).state != "done"
    containers.works = True
    await db.execute(
        "UPDATE job_completion_commands SET run_after=now() WHERE id=$1", command
    )
    await db.execute(
        "UPDATE completion_effects SET run_after=now() WHERE producer_id=$1", command
    )
    result = await _finalize(db, owner, controller, command, containers)

    assert result.outcome["actions"] == ["k8s workspace released"]
    assert containers.released == ["history"]
    assert (await _context(db, owner))["snapshot"]["source_type"] == "vm"


# --- crashes -----------------------------------------------------------------


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "crash",
    [
        "saved",
        "marked",
        "purge_admitted",
        "purged",
        "keep_admitted",
        "keep_deleted",
        "keep_recorded",
    ],
)
async def test_a_crash_at(db, monkeypatch, crash):
    owner, _identity, controller = await _ended_job(db)
    _manager, _reconciler, store = _start(db, controller)
    keeps = crash.startswith("keep")
    if keeps:
        store.works = False
        for _ in range(4):
            await _end(db, owner, controller, "archive")
            await _set_vm(db, owner, save_retry_at=0)

    async def killed(*_args, **_kwargs):
        raise Killed

    with monkeypatch.context() as once:
        if crash == "saved":
            once.setattr(store, "after", killed)
        elif crash == "marked":
            admit = job_vm_final_save.acquire_vm_cleanup_permit

            async def admit_unsaved(*args, **kwargs):
                if store.saves:
                    raise Killed
                return await admit(*args, **kwargs)

            once.setattr(job_vm_final_save, "acquire_vm_cleanup_permit", admit_unsaved)
        elif crash in {"purge_admitted", "keep_admitted"}:
            once.setattr(controller, "release_vm_captured", killed)
        elif crash == "keep_deleted":
            once.setattr(controller, "rootdisk_went_with_vm", killed)
        else:
            once.setattr(job_vm_final_save, "complete_vm_cleanup_permit", killed)
        with pytest.raises(Killed):
            await _end(db, owner, controller, "archive")

    if crash == "saved":
        # The pause of the save that was cut off.
        assert await _end(db, owner, controller, "archive") == ["vm kept, save is due"]
        await _set_vm(db, owner, save_retry_at=0)
    else:
        # Whatever is open goes on as what it is.
        store.works = True
    done = await _end(db, owner, controller, "archive")

    assert await _admissions(db, owner) == [(RELEASE, "completed")]
    assert controller.deletes == [{"purge_disk": not keeps}]
    assert controller.disk_present is keeps
    if keeps:
        assert store.saves == ["strict"] * 5
        assert (await _vm(db, owner))["rootdisk"] == "kept"
        assert done == ["vm compute released; rootdisk retained"]
    else:
        assert store.saves == ["strict"] * (2 if crash == "saved" else 1)
        assert done == ["vm released"]


@pytest.mark.asyncio
@pytest.mark.parametrize("lane", ["stateless", "pinned"])
async def test_a_save_that_a_crash_cut_off_counts(db, lane):
    """A save that kills the orchestrator each time must come to an end."""
    owner, _identity, controller = await _ended_job(db)
    if lane == "stateless":
        await _to_stateless(db, owner)
    _manager, reconciler, store = _start(db, controller)

    async def killed():
        raise Killed

    store.during = killed
    for tries in range(1, 6):
        with pytest.raises(Killed):
            await _end(db, owner, controller, "archive")
        assert store.saves == ["strict"] * tries
        # Its time is not over: it may still run.
        assert job_vm_final_save.save_tries(await _context(db, owner)) == tries - 1
        await _set_vm(db, owner, save_retry_at=0)
    await _again(db, owner, controller, reconciler)

    assert store.saves == ["strict"] * 5
    assert controller.deletes == [{"purge_disk": False}] and controller.disk_present


@pytest.mark.asyncio
@pytest.mark.parametrize("who", ["end", "reaper"])
async def test_nobody_gives_up_while_the_last_save_runs(db, who):
    owner, _identity, controller = await _ended_job(db)
    _manager, reconciler, store = _start(db, controller)
    await _four_failed(db, owner, controller, store)
    store.works = True

    async def another_replica():
        store.during = None
        if who == "reaper":
            await reconciler.tick()
        else:
            assert await _end(db, owner, controller, "archive") == [
                "vm kept, save is due"
            ]
        assert controller.deletes == []

    store.during = another_replica

    assert await _end(db, owner, controller, "archive") == ["vm released"]

    assert controller.deletes == [{"purge_disk": True}]


@pytest.mark.asyncio
async def test_a_keep_left_open_is_finished_by_the_minute_pass(db, monkeypatch):
    """Also of a cancelled Job, whose Resume waits for it."""
    owner, _identity, controller = await _ended_job(db, "cancelled")
    await _cancelled_child(db, owner)
    _manager, _reconciler, store = _start(db, controller)
    store.works = False
    await _set_vm(
        db,
        owner,
        snapshot_attempts=5,
        snapshot_attempts_claim=job_vm_final_save.claim_digest(
            await _context(db, owner)
        ),
    )
    with monkeypatch.context() as once:
        once.setattr(controller, "release_vm_captured", AsyncMock(side_effect=Killed))
        with pytest.raises(Killed):
            await _end(db, owner, controller, "archive")
    assert await _open_admissions(db, owner) == [(RELEASE, None)]

    assert await _controls(db, controller).reconcile_terminal_vm_cleanups() == 1

    assert controller.deletes == [{"purge_disk": False}] and controller.disk_present
    assert await _admissions(db, owner) == [(RELEASE, "completed")]
    assert "_stateless_cancel_cleanup_pending" not in await _context(db, owner)


@pytest.mark.asyncio
async def test_a_purge_that_s36_of_the_version_before_admitted_goes_on(db):
    """Under its own request, once. Nobody can take it back."""
    from uuid import uuid5

    from orchestrator.services.vm_workspace_recovery_store import (
        cleanup_intent_digest,
    )

    owner, identity, controller = await _ended_job(db)
    _manager, _reconciler, store = _start(db, controller)
    command = await _command(db, owner)
    permit = await VMWorkspaceRecoveryStore(db).acquire_cleanup_permit(
        owner_kind="job",
        owner_id=owner,
        pvc_uid=UUID(identity["pvc_uid"]),
        request_id=uuid5(command, f"vm:{identity['pvc_uid']}"),
        source="completion_workspace_teardown",
        intent_digest=cleanup_intent_digest(
            {
                "provision_generation": identity["generation"],
                "purge_disk": True,
                "vm_uid": identity["vm_uid"],
                "owner_kind": "job",
                "owner_id": str(owner),
                "pvc_uid": identity["pvc_uid"],
                "resource": "vm",
                "source": "completion_workspace_teardown",
            }
        ),
    )
    assert permit.allowed

    result = await _finalize(db, owner, controller, command)

    assert result.state == "done"
    assert await _admissions(db, owner) == [
        ("completion_workspace_teardown", "completed")
    ]
    assert not controller.disk_present


# --- somebody else in the VM -------------------------------------------------


@pytest.mark.asyncio
@ROUTES
@pytest.mark.parametrize("lane", ["stateless", "pinned"])
@pytest.mark.parametrize("saves", [True, False], ids=["saves", "save_fails"])
async def test_a_running_child_keeps_its_vm(db, caplog, route, lane, saves):
    owner, _identity, controller = await _ended_job(db)
    if lane == "stateless":
        await _to_stateless(db, owner)
    _manager, reconciler, store = _start(db, controller)
    store.works = saves
    critic = await _critic(db, owner)

    with caplog.at_level(logging.INFO):
        assert await _end(db, owner, controller, route) == ["vm kept, save is due"]
        assert (await _vm(db, owner))["save_retry_at"] > time.time()
        # Also after more passes than there are tries.
        for _ in range(6):
            await _again(db, owner, controller, reconciler)

    assert store.saves == [] and controller.deletes == []
    assert await _admissions(db, owner) == []
    assert job_vm_final_save.save_tries(await _context(db, owner)) == 0
    assert _loud(caplog) == []

    await db.execute("UPDATE jobs SET status='completed' WHERE id=$1", critic)
    for _ in range(1 if saves else 5):
        await _again(db, owner, controller, reconciler)
    if lane == "pinned":
        # It saves in one pass and deletes in the next.
        await _again(db, owner, controller, reconciler)
    assert store.saves == ["strict"] * (1 if saves else 5)
    assert controller.deletes == [{"purge_disk": saves}]


@pytest.mark.asyncio
@ROUTES
@pytest.mark.parametrize("saves", [True, False], ids=["saves", "fifth_fails"])
async def test_a_child_that_starts_during_the_save_keeps_its_vm(db, route, saves):
    owner, _identity, controller = await _ended_job(db)
    _manager, reconciler, store = _start(db, controller)
    await _four_failed(db, owner, controller, store)
    store.works = saves
    critics = []

    async def starts():
        store.during = None
        critics.append(await _critic(db, owner))

    store.during = starts

    assert await _end(db, owner, controller, route) == ["vm kept, save is due"]

    assert store.saves == ["strict"] * 5 and controller.deletes == []
    assert await _open_admissions(db, owner) == []
    assert job_vm_final_save.save_tries(await _context(db, owner)) == 4
    await db.execute("UPDATE jobs SET status='completed' WHERE id=$1", critics[0])
    await _set_vm(db, owner, save_retry_at=0)
    await _end(db, owner, controller, "archive")
    assert store.saves == ["strict"] * 6
    assert controller.deletes == [{"purge_disk": saves}]


@pytest.mark.asyncio
@pytest.mark.parametrize("lane", ["stateless", "pinned"])
async def test_without_a_store_a_running_child_keeps_its_vm_too(db, lane):
    owner, _identity, controller = await _ended_job(db)
    if lane == "stateless":
        await _to_stateless(db, owner)
    controller.connect(db)
    critic = await _critic(db, owner)

    assert await _end(db, owner, controller, "archive") == ["vm kept, save is due"]

    assert controller.vm_present
    await db.execute("UPDATE jobs SET status='completed' WHERE id=$1", critic)
    assert await _end(db, owner, controller, "archive") == ["vm released"]


@pytest.mark.asyncio
@ROUTES
async def test_an_open_ide_is_no_error(db, caplog, route):
    owner, identity, controller = await _ended_job(db)
    await _to_stateless(db, owner)
    _manager, _reconciler, store = _start(db, controller)
    await _lease(db, owner, identity, closed="NULL")
    background = _controls(db, controller).reconcile_terminal_vm_cleanups

    with caplog.at_level(logging.INFO):
        assert await _end(db, owner, controller, route) == ["vm kept, save is due"]
        await _minutes_pass(db, owner)
        assert await background() == 0

    assert _loud(caplog) == []
    assert controller.vm_present and await _admissions(db, owner) == []
    assert store.saves == []
    await db.execute("UPDATE vm_idle_access_leases SET closed_at=clock_timestamp()")
    await _minutes_pass(db, owner)
    assert await background() == 1
    assert store.saves == ["strict"] and not controller.disk_present


@pytest.mark.asyncio
async def test_commands_off_the_container_goes_and_the_vm_waits_for_the_child(db):
    owner, controller, store, containers = await _upgraded(db)
    _manager, reconciler, store = _start(db, controller)
    critic = await _critic(db, owner)

    output = await run_completion_workspace_teardown(
        str(owner), None, dependencies=_effects(db, controller, containers)
    )

    assert output == {
        "actions": ["k8s workspace released", "vm kept, save is due"],
        "teardown_disposition": "completed",
    }
    # A clean-up of the whole workspace would hold everything after it.
    assert await _admissions(db, owner) == []
    await db.execute("UPDATE jobs SET status='completed' WHERE id=$1", critic)
    for _ in range(2):
        await _again(db, owner, controller, reconciler)
    assert store.saves == ["strict"]
    assert controller.deletes == [{"purge_disk": True}]


# --- the store is asked ------------------------------------------------------


async def _saved(db, owner, controller, store):
    """Saved, and the process ended before the clean-up."""
    assert await _save(db, owner, controller, store)
    assert store.saves == ["strict"]


@pytest.mark.asyncio
@pytest.mark.parametrize("who", ["archive", "s36", "reaper"])
async def test_an_archive_that_is_gone_is_made_again(db, who):
    owner, _identity, controller = await _ended_job(db)
    _manager, reconciler, store = _start(db, controller)
    await _saved(db, owner, controller, store)
    store.stored = False

    async def uploaded():
        store.stored = True

    store.during = uploaded
    if who == "reaper":
        for _ in range(3):
            await _ticks(db, owner, reconciler, 1)
    else:
        assert await _end(db, owner, controller, who) == ["vm released"]

    assert store.saves == ["strict"] * 2
    assert controller.deletes == [{"purge_disk": True}]


@pytest.mark.asyncio
@pytest.mark.parametrize("who", ["archive", "s36", "reaper"])
async def test_without_a_clear_answer_of_the_store_the_vm_waits(db, caplog, who):
    owner, _identity, controller = await _ended_job(db)
    _manager, reconciler, store = _start(db, controller)
    await _saved(db, owner, controller, store)
    store.stored = OSError("connection lost")

    async def end():
        if who == "reaper":
            await _ticks(db, owner, reconciler, 1)
        else:
            return await _end(db, owner, controller, who)

    with caplog.at_level(logging.INFO):
        for _ in range(6):
            assert await end() in (None, ["vm kept, save is due"])

    assert controller.vm_present and await _admissions(db, owner) == []
    assert store.saves == ["strict"] and _loud(caplog) == []
    assert job_vm_final_save.save_tries(await _context(db, owner)) == 0
    # Nothing is saved again: the archive was there all the time.
    store.stored = True
    await end()
    assert store.saves == ["strict"]
    assert controller.deletes == [{"purge_disk": True}]


@pytest.mark.asyncio
async def test_a_save_that_the_store_does_not_have_has_failed(db):
    owner, _identity, controller = await _ended_job(db)
    _manager, _reconciler, store = _start(db, controller)
    store.stored = False

    for _ in range(5):
        assert controller.deletes == []
        await _end(db, owner, controller, "archive")
        if controller.vm_present:
            await _set_vm(db, owner, save_retry_at=0)

    assert store.saves == ["strict"] * 5
    assert controller.deletes == [{"purge_disk": False}] and controller.disk_present


# --- a Job that goes on ------------------------------------------------------


@pytest.mark.asyncio
@ROUTES
@pytest.mark.parametrize("save", ["works", "fifth_failed"])
async def test_a_resume_during_the_save_keeps_the_vm(db, route, save):
    owner, _identity, controller = await _ended_job(db, "failed")
    _manager, _reconciler, store = _start(db, controller)

    async def resumed():
        await _resume_ended(db, owner, "failed")

    # Commands on, a Resume waits for the command that ends the Job.
    if save == "works":
        store.after = resumed
    else:
        await _four_failed(db, owner, controller, store)
        store.during = resumed

    assert await _end(db, owner, controller, route) == ["vm kept, save is due"]

    assert controller.vm_present and controller.deletes == []
    assert await _admissions(db, owner) == []
    await _run_again(db, owner)


async def _an_older_version_resumes(db, monkeypatch, owner):
    """It did not ask whether a Delete is open. This one does, and refuses."""
    go_on = {"queued_feedback": "go on"}
    assert not await db.queue_job_for_resume(str(owner), go_on)
    with monkeypatch.context() as older:
        older.setattr(postgres, "_ENDED_JOB_VM_CLEANUP_OPEN_SQL", "FALSE")
        await _resume_ended(db, owner, "failed")


@pytest.mark.asyncio
@pytest.mark.parametrize("saves", [True, False])
@pytest.mark.parametrize("began", ["delete", "end"])
async def test_work_after_an_open_purge_is_not_lost(db, monkeypatch, saves, began):
    """A Delete gave up the files of its time, and the Job's own end had saved them.
    Neither knows those made after a Resume."""
    owner, _identity, controller = await _ended_job(db, "failed")
    _manager, _reconciler, store = _start(db, controller)
    release = controller.release_vm_captured
    controller.release_vm_captured = AsyncMock(side_effect=RuntimeError("no answer"))
    if began == "delete":
        with pytest.raises(HTTPException) as refused:
            await _delete_by_person(db, controller, owner)
        assert refused.value.status_code == 503
    else:
        with pytest.raises(RuntimeError, match="no answer"):
            await _end(db, owner, controller, "archive")
    assert await _open_admissions(db, owner) == [(RELEASE, None)]
    controller.release_vm_captured = release
    before = list(store.saves)

    if began == "delete":
        await _an_older_version_resumes(db, monkeypatch, owner)
    else:
        await _resume_ended(db, owner, "failed")
    await _run_again(db, owner)
    await _set_status(db, owner, "failed")
    store.works = saves

    done = await _end(db, owner, controller, "archive")

    if saves:
        assert done == ["vm released"]
        assert store.saves == [*before, "strict"]
        assert controller.deletes == [{"purge_disk": True}]
    else:
        assert done == ["vm kept, save is due"]
        assert controller.deletes == [] and controller.disk_present
        assert await _admissions(db, owner) == []


@pytest.mark.asyncio
async def test_a_resume_takes_a_refused_delete_back(db, monkeypatch):
    """Also when nothing claimed the Job before it ended again."""
    owner, _identity, controller = await _ended_job(db, "failed")
    _manager, _reconciler, store = _start(db, controller)
    release = controller.release_vm_captured
    controller.release_vm_captured = AsyncMock(side_effect=RuntimeError("no answer"))
    with pytest.raises(HTTPException):
        await _delete_by_person(db, controller, owner)
    controller.release_vm_captured = release
    await _an_older_version_resumes(db, monkeypatch, owner)
    await _set_status(db, owner, "cancelled")
    store.works = False

    assert await _end(db, owner, controller, "archive") == ["vm kept, save is due"]

    assert controller.disk_present


@pytest.mark.asyncio
@pytest.mark.parametrize("sent", ["stop_from_outside", "delete_of_the_disk"])
async def test_a_purge_that_was_sent_is_not_taken_back(db, monkeypatch, sent):
    """A Resume does not undo a Delete that has begun: the record of the VM says
    that it retires, so nobody can work in it any more. The next end of the Job
    finishes the Delete."""
    owner, identity, controller = await _ended_job(db, "failed")
    _manager, _reconciler, store = _start(db, controller)
    if sent == "stop_from_outside":
        monkeypatch.setattr(
            vm_provisioner_module,
            "retire_managed_repository_processes",
            AsyncMock(return_value=False),
        )
        with pytest.raises(HTTPException) as refused:
            await _delete_by_person(db, controller, owner)
        assert refused.value.detail["code"] == "vm_stop_unproven"
        assert controller.deletes == [{"purge_disk": False}]
        assert (await _vm(db, owner))["status"] == "retiring_process_zero"
    else:
        release = controller.release_vm_captured
        controller.release_vm_captured = AsyncMock(side_effect=RuntimeError("lost"))
        with pytest.raises(HTTPException):
            await _delete_by_person(db, controller, owner)
        controller.release_vm_captured = release
        # The controller asks for it before it deletes the disk.
        await db.execute(
            "INSERT INTO vm_workspace_cleanup_admissions "
            "(id,owner_kind,owner_id,pvc_uid,source,request_id,intent_digest,"
            "parent_admission_id) SELECT gen_random_uuid(),'job',$1,$2::uuid,"
            "'controller_rootdisk_delete',gen_random_uuid(),'sha256:child',id "
            "FROM vm_workspace_cleanup_admissions WHERE owner_id=$1 AND source=$3",
            owner,
            identity["pvc_uid"],
            RELEASE,
        )
    await _an_older_version_resumes(db, monkeypatch, owner)
    await _set_status(db, owner, "failed")
    recovery = VMWorkspaceRecoveryStore(db)
    captured = await controller.capture_vm_teardown_identity(str(owner))

    assert not await recovery.withdraw_unsent_job_terminal_purge(
        str(owner), captured, store_configured=True
    )

    assert await _open_admissions(db, owner) == [(RELEASE, None)]
    if sent == "stop_from_outside":
        with pytest.raises(RuntimeError, match="retry_pending"):
            await _end(db, owner, controller, "archive")
        await _time_passes(db, owner, STOP_WITHOUT_GUEST_SETTLE_S)
        assert await _end(db, owner, controller, "archive") == ["vm released"]
        assert store.saves == []
        assert controller.deletes == [{"purge_disk": False}, {"purge_disk": True}]


@pytest.mark.asyncio
async def test_the_next_end_after_a_cancel_is_not_held_by_its_marker(db):
    """Cancel, save due, Resume, and the Job ends by itself."""
    owner, identity, controller = await _ended_job(db, "cancelled")
    _manager, _reconciler, store = _start(db, controller)
    # As the Cancel of a pinned Job leaves it.
    marker = {
        "version": 1,
        "source": "cancel",
        "provision_generation": identity["generation"],
    }
    await db.execute(
        "UPDATE jobs SET context=context||$2::jsonb WHERE id=$1",
        owner,
        json.dumps({"_job_terminal_vm_cleanup": marker}),
    )
    store.works = False
    assert await _end(db, owner, controller, "archive") == ["vm kept, save is due"]
    await _resume_ended(db, owner, "cancelled")
    assert "_job_terminal_vm_cleanup" not in await _context(db, owner)
    await _run_again(db, owner)
    await _set_status(db, owner, "completed")
    await _to_stateless(db, owner)
    store.works = True
    await _minutes_pass(db, owner)

    assert await _controls(db, controller).reconcile_terminal_vm_cleanups() == 1

    assert controller.deletes == [{"purge_disk": True}]


@pytest.mark.asyncio
async def test_a_cancel_does_not_wait_for_the_save(db):
    """The Job is cancelled, may be resumed, and its VM is saved later."""
    owner, _identity, controller = await _ended_job(db, "cancelled")
    await _cancelled_child(db, owner)
    _manager, _reconciler, store = _start(db, controller)
    store.works = False
    controls = _controls(db, controller)

    assert await controls.wait_for_stateless_cancel_settle(
        str(owner), timeout_seconds=0
    )

    assert "_stateless_cancel_cleanup_pending" not in await _context(db, owner)
    assert controller.vm_present and await _admissions(db, owner) == []
    store.works = True
    await _minutes_pass(db, owner)
    assert await controls.reconcile_terminal_vm_cleanups() == 1
    assert controller.deletes == [{"purge_disk": True}]


# --- an approved Job ---------------------------------------------------------


@pytest.mark.asyncio
@COMMANDS
@pytest.mark.parametrize("saves", [True, False], ids=["saved", "not_saved"])
@pytest.mark.parametrize("answer", [True, None], ids=["owns_its_disk", "no_answer"])
async def test_an_approved_job_loses_no_unsaved_disk(
    db, monkeypatch, tmp_path, answer, saves, commands
):
    """Approve of a final review, whose VM then ends like that of any Job."""
    from tests.test_vm_idle_lifecycle_real_postgres import _schema
    from tests.test_vm_idle_terminal_review_real_postgres import (
        _quiet_forge,
        controls_for,
        seed_final_review,
    )

    monkeypatch.setenv("VM_IDLE_LIFECYCLE_ENABLED", "true")
    await _schema(db)
    owner, _episode, identity, _command_id = await seed_final_review(db)
    await db.execute(
        "UPDATE jobs SET context=jsonb_set(context,$2::text[],'{\"version\":1}') "
        "WHERE id=$1",
        owner,
        [job_vm_final_save.WORKSPACE_DISPATCH_AUTHORITY_CONTEXT_KEY],
    )
    if not commands:
        await db.execute(
            "UPDATE jobs SET workspace_idle_episode=NULL,"
            "workspace_idle_revision=workspace_idle_revision+1 WHERE id=$1",
            owner,
        )
    controller = ControllerFake(identity)
    controller.owns_disk = answer is True
    _manager, _reconciler, store = _start(db, controller, commands=commands)
    store.works = saves
    controls = await controls_for(
        db, monkeypatch, tmp_path, commands=commands, takes_its_disk=answer
    )
    _quiet_forge(controls, monkeypatch)
    if answer is None:
        controller.hides = {"rootdisk_outlives_vm"}

    result = await controls.approve_job(
        str(owner),
        user={"id": "reviewer"},
        job=await db.get_job(str(owner)),
        request=None,
    )
    assert result["status"] == "approved"
    marker = (await _context(db, owner))["_job_terminal_vm_cleanup"]
    assert marker["source"] == "approve"

    background = _controls(db, controller).reconcile_terminal_vm_cleanups
    for _ in range(8):
        await background()
        await _minutes_pass(db, owner)

    if saves:
        assert store.saves == ["strict"]
        assert controller.deletes == [{"purge_disk": True}]
        assert "_job_terminal_vm_cleanup" not in await _context(db, owner)
    else:
        assert controller.deletes == []
        assert controller.vm_present and controller.disk_present
        assert await _open_admissions(db, owner) == []
