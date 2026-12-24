"""The sleep contract for container jobs: pinned and stateless, without and
with a volume.

The rules are in ``tests/sleep_contract.py``. :class:`JobKind` drives a job
through the lifecycle tick, the release worker, the wake, the dispatcher, the
IDE's wake, Resume, Cancel and Delete, all production code against the real
schema. The cluster, the snapshot store and the quiesce are the fakes of
``test_container_idle_release_real_postgres`` and
``test_job_workspace_wake_real_postgres``; here they also move files, so that a
rule can read them back.
"""

import asyncio
import dataclasses
from datetime import timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest_asyncio
from kubernetes.client.exceptions import ApiException

from orchestrator.services import container_idle_release as release_module
from orchestrator.services import job_workspace_wake as wake_module
from orchestrator.services.container_idle_release import ContainerIdleReleaseService
from orchestrator.services.container_idle_release_store import (
    idle_release_settle_admitted,
    open_release_of_current_pod,
)
from orchestrator.services.container_lifecycle_view import container_job_lifecycle_view
from orchestrator.services.container_provisioner import ContainerProvisioner
from orchestrator.services.ide_access_lease import IdeAccessLease
from orchestrator.services.ide_session import IdeSessionService
from orchestrator.services.job_workspace_quiesce import QuiesceResult
from orchestrator.services.job_workspace_wake import (
    WakeDependencies,
    job_workspace_needs_wake,
)
from orchestrator.services.lifecycle import WorkspaceInstanceManager
from orchestrator.services.workspace_suspension import WorkspaceSuspensionService
from shared.worker_queue import complete_worker_batch
from tests import test_b11_job_dispatcher as dispatch_tests
from tests.sleep_contract import SleepContract, SleepKind, Storage
from tests.test_container_idle_release_real_postgres import (
    _schema_applied,  # noqa: F401
    db as _db_fixture,
    no_cleanup_flag,  # noqa: F401
    pg_dsn,  # noqa: F401
    postgres_db_fixture,  # noqa: F401
    quiesce,  # noqa: F401
    switch_on,  # noqa: F401
    waiting_pod_job,
)
from tests.test_container_idle_release_store_real_postgres import (
    INHERITS,
    add_command,
    add_control_claim,
    add_worker_batch,
    insert_job,
    remove_work,
)
from tests.test_container_idle_wait_real_postgres import job_row, write_past_the_guards
from tests.test_job_end_during_wake_real_postgres import past_the_open_call
from tests.test_job_restore_creation_real_postgres import (
    pod_turns_ready,
    pods_start_as,
)
from tests.test_job_workspace_wake_real_postgres import (
    a_claim,
    claim_as_a_worker,
    dispatcher_for,
    job_controls_for,
    person_resumes,
    ready_agent,
    restorable,
    terminates_when_deleted,
    volumes_on,
    worker_unit,
)
from tests.test_sandbox_workspace_provisioner import stub_plan_inputs
from tests.test_sleep_contract_sessions_real_postgres import Killed, ObjectsWithFiles

db = _db_fixture

# One row each time the job is claimed: by the agent it is delivered to, or by
# a worker.
COUNT_WORK_STARTS = """
CREATE TABLE IF NOT EXISTS sleep_contract_job_starts (job_id uuid NOT NULL);
CREATE OR REPLACE FUNCTION sleep_contract_count_job_start() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO public.sleep_contract_job_starts VALUES (NEW.id);
    RETURN NULL;
END $$;
DROP TRIGGER IF EXISTS sleep_contract_count_job_start ON jobs;
CREATE TRIGGER sleep_contract_count_job_start
AFTER UPDATE OF status ON jobs FOR EACH ROW
WHEN (NEW.status = 'processing' AND OLD.status IS DISTINCT FROM 'processing')
EXECUTE FUNCTION sleep_contract_count_job_start();
"""


class _Volume(dict):
    """A volume of a Pod manifest that also reads like the client's model, as
    the lifecycle tick reads it."""

    def __getattr__(self, name):
        first, *rest = name.split("_")
        try:
            return self[first + "".join(part.capitalize() for part in rest)]
        except KeyError as exc:
            raise AttributeError(name) from exc


class JobObjects(ObjectsWithFiles):
    """The fake cluster's objects of a job, each with its files."""

    def __setitem__(self, kind, value):
        if kind == "pod":
            value.spec.volumes = [
                _Volume(volume) if isinstance(volume, dict) else volume
                for volume in value.spec.volumes
            ]
        super().__setitem__(kind, value)


class JobKind(SleepKind):
    """A container job, over the case of the idle release's own tests."""

    holds = (
        "command",
        "parked_command",
        "control_claim",
        "worker_batch",
        "shared_child",
        "assigned_agent",
    )
    # A failed try is dropped, and the next one comes a wait period later.
    failures_before_attention = 1

    def __init__(self, w, db, monkeypatch, tmp_path, *, lane, commands_on):
        self.keeps_volume = w.claim is not None
        self.label = f"{lane.capitalize()} job " + (
            "on a volume" if self.keeps_volume else "without a volume"
        )
        self.owner_id = str(w.job_id)
        self.storage = Storage()
        self._w = w
        self._db = db
        self._monkeypatch = monkeypatch
        self._tmp_path = tmp_path
        self._lane = lane
        self._commands_on = commands_on
        self._minutes = 0
        self._cut = None
        self._cut_reached = False
        self._killed = False
        self._sleep_is_broken = False
        self._wake_is_broken = False
        self._time_has_passed = False
        self._wait_starts_over = False
        self._connection = None
        self._child = None
        self._fake_the_cluster()
        self._save_files_with_the_capture()
        self._stop_at_the_cuts()
        self._begin_a_process(w.provisioner)

    # --- the fakes: files, cuts and failures ----------------------------------

    def _fake_the_cluster(self):
        w, api = self._w, self._w.provisioner._core_api
        if self.keeps_volume:
            w.cluster.resources["pvc"] = a_claim(w, w.claim)
        objects = JobObjects(w.cluster.resources, self.storage)
        w.cluster.resources = objects

        def read(kind):
            def reading(*, name, **_):
                # A sweep may ask for the objects of an earlier test's job.
                if kind not in objects or objects[kind].metadata.name != name:
                    raise ApiException(status=404)
                return objects[kind]

            return reading

        def delete(kind):
            def deleting(*, name, body, **_):
                found = read(kind)(name=name)
                assert body["preconditions"]["uid"] == found.metadata.uid
                del objects[kind]

            return deleting

        api.read_namespaced_persistent_volume_claim.side_effect = read("pvc")
        api.read_namespaced_service.side_effect = read("service")
        api.delete_namespaced_persistent_volume_claim.side_effect = delete("pvc")
        api.delete_namespaced_service.side_effect = delete("service")
        api.list_namespaced_pod.side_effect = lambda **_: SimpleNamespace(
            items=[objects["pod"]] if "pod" in objects else []
        )
        w.restore = restorable(w, self._monkeypatch)
        volumes_on(w, self._monkeypatch)
        w.provisioner._pvc_enabled = self.keeps_volume
        # A new Pod starts, and runs once the creation waits for it.
        pods_start_as(w, "Pending")
        terminates_when_deleted(w)
        terminate = api.delete_namespaced_pod.side_effect

        def delete_pod(*, name, body=None, **kwargs):
            pod = objects.get("pod")
            if pod is None or pod.metadata.uid != w.runtime:
                return terminate(name=name, body=body, **kwargs)
            # The job's first Pod is a client model, gone at once.
            assert body["preconditions"]["uid"] == w.runtime
            del objects["pod"]

        api.delete_namespaced_pod.side_effect = delete_pod

    def _save_files_with_the_capture(self):
        snapshots = self._w.snapshots
        capture = snapshots.capture_vm_snapshot

        async def capture_with_files(*args, **kwargs):
            files = dict(self._home() or {})
            captured = await capture(*args, **kwargs)
            if captured:
                self.storage.archive = files
            return captured

        snapshots.capture_vm_snapshot = capture_with_files

    def _stop_at_the_cuts(self):
        """The steps between which a sleep can be cut."""
        authority = release_module.idle_release_authority
        finish = release_module.finish_idle_release

        async def authority_after_the_cut(*args, **kwargs):
            # First asked right before the processes are stopped.
            await self._reached("before_stop")
            return await authority(*args, **kwargs)

        async def stop_the_processes(**_kwargs):
            if self._sleep_is_broken and self.keeps_volume:
                # With a volume nothing is captured or verified: this is the
                # last step before the settle.
                return QuiesceResult(False, "timeout", None)
            await self._reached("after_stop")
            return QuiesceResult(True, "ok", 0)

        async def finish_after_the_cut(*args, **kwargs):
            await self._reached("after_delete")
            return await finish(*args, **kwargs)

        for name, step in (
            ("idle_release_authority", authority_after_the_cut),
            ("quiesce_job_workspace", stop_the_processes),
            ("finish_idle_release", finish_after_the_cut),
        ):
            self._monkeypatch.setattr(release_module, name, step)

    def _begin_a_process(self, provisioner):
        """What one orchestrator has in memory, on this case's cluster."""
        w = self._w
        w.provisioner = provisioner
        self._monkeypatch.setattr(provisioner, "_snapshot_service", w.snapshots)
        wait_for_ready = ContainerProvisioner._wait_for_ready

        async def start_the_new_pod(*args, **kwargs):
            await self._reached("during_wake")
            if self._wake_is_broken:
                return None
            pod_turns_ready(w)
            return await wait_for_ready(provisioner, *args, **kwargs)

        async def extract(*_args, **_kwargs):
            if self.storage.archive is None:
                return False
            self._home().update(self.storage.archive)
            return True

        provisioner._wait_for_ready = start_the_new_pod
        self._suspension = WorkspaceSuspensionService()
        self._suspension.connect(self._db, w.snapshots, provisioner)
        self._suspension._extract_snapshot = extract
        self._service = ContainerIdleReleaseService(
            db=self._db,
            provisioner=provisioner,
            snapshot_service=w.snapshots,
            suspension=self._suspension,
        )
        wakes = WakeDependencies(store=self._db, workspace_suspension=self._suspension)
        self._manager = WorkspaceInstanceManager(
            provisioner,
            self._suspension,
            w.snapshots,
            self._db,
            completion_commands_enabled=self._commands_on,
            completion_router=AsyncMock() if self._commands_on else None,
            idle_release=self._service,
            wake_dependencies=wakes,
        )
        self._ide = IdeSessionService()
        self._ide._db = self._db
        self._ide._wake_dependencies = wakes

    def _home(self):
        """The files of the running Pod, or None."""
        pod = self._w.cluster.resources.get("pod")
        if pod is None or not all(
            status.ready for status in pod.status.container_statuses
        ):
            return None
        return self.storage.computes[pod.metadata.uid]

    async def _reached(self, at):
        if self._cut is None or self._cut[0] != at:
            return
        _at, then = self._cut
        self._cut = None
        self._cut_reached = True
        if then is None:
            # Noted here: a task or the dispatcher may keep the exception.
            self._killed = True
            raise Killed(at)
        await then()

    async def _run(self, work):
        """Run ``work``, unless and until the orchestrator is killed: then
        nothing runs before :meth:`restart`."""
        if self._killed:
            work.close()
            return
        try:
            await work
        except Killed:
            pass

    # --- the job --------------------------------------------------------------

    async def _row(self):
        return await job_row(self._db, self._w.job_id)

    async def start_waiting(self, *, minutes):
        """Its agent or its worker handed the job over for review."""
        await self._db.execute(
            "UPDATE jobs SET status='pending_review', assigned_agent_id=NULL "
            "WHERE id=$1",
            self._w.job_id,
        )
        batch = await self._db.fetchrow(
            "SELECT lease_token,input_seq FROM run_queue "
            "WHERE unit_id=$1 AND state='leased'",
            self._w.job_id,
        )
        if batch is not None:
            async with self._db.acquire() as conn:
                ended = await complete_worker_batch(
                    conn,
                    unit_id=self._w.job_id,
                    lease_token=batch["lease_token"],
                    consumed_seq=batch["input_seq"],
                )
            assert ended == "done"
        self._minutes = minutes
        await self._age_the_wait()
        await self._db.execute("DELETE FROM sleep_contract_job_starts")

    async def _age_the_wait(self):
        """The wait, a failed try and every connection before it are
        ``minutes`` old. The tick enters the wait of a job on its Pod."""
        await self._manager.reconcile_idle_waits(await self._manager.list_instances())
        await self._set_time(
            "workspace_idle_episode",
            "jsonb_set(workspace_idle_episode,'{entered_at}',to_jsonb($2::text))",
            self._minutes,
        )
        await self._age_the_last_try(self._minutes)
        await self._db.execute(
            "UPDATE workspace_access_leases "
            "SET closed_at=clock_timestamp() - make_interval(mins => $2) "
            "WHERE owner_kind='job' AND owner_id=$1",
            self._w.job_id,
            self._minutes,
        )

    async def _age_the_last_try(self, minutes):
        await self._set_time(
            "context->'last_idle_release'",
            "jsonb_set(context,'{last_idle_release,finished_at}',to_jsonb($2::text))",
            minutes,
            column="context",
        )

    async def _set_time(self, there, value, minutes, *, column=None):
        """Write the time ``minutes`` ago, on the database's clock, into a
        document of the job, if it has it."""
        now = await self._db.fetchval("SELECT clock_timestamp()")
        await write_past_the_guards(
            self._db,
            f"UPDATE jobs SET {column or there}={value} "
            f"WHERE id=$1 AND {there} IS NOT NULL",
            self._w.job_id,
            (now - timedelta(minutes=minutes)).isoformat(),
        )

    async def hold(self, name):
        db, job_id = self._db, self._w.job_id
        if name == "command":
            await add_command(db, job_id, "pending")
        elif name == "parked_command":
            await add_command(db, job_id, "parked")
        elif name == "control_claim":
            await add_control_claim(db, job_id, seconds_left=3600)
        elif name == "worker_batch":
            await add_worker_batch(db, job_id, "leased")
        elif name == "shared_child":
            self._child = await insert_job(
                db, parent_id=job_id, context=INHERITS, status="processing"
            )
        elif name == "assigned_agent":
            await db.execute(
                "UPDATE jobs SET assigned_agent_id=$2::uuid WHERE id=$1",
                job_id,
                await ready_agent(db),
            )
        else:
            raise NotImplementedError(name)

    async def finish(self, name):
        if name == "shared_child":
            await self._db.execute(
                "UPDATE jobs SET status='completed' WHERE id=$1", self._child
            )
        elif name == "assigned_agent":
            await self._db.execute(
                "UPDATE jobs SET assigned_agent_id=NULL WHERE id=$1", self._w.job_id
            )
        else:
            await remove_work(self._db, self._w.job_id)
            await self._db.execute(
                "UPDATE jobs SET execution_lane=$2 WHERE id=$1",
                self._w.job_id,
                self._lane,
            )
        await self._age_the_wait()

    async def write(self, name, text):
        self._home()[name] = text
        if self.keeps_volume and name not in (self.storage.archive or {}):
            # Saved once, before the installation had volumes.
            self.storage.archive = {**(self.storage.archive or {}), name: text}
            await self._db.merge_snapshot_context(
                self.owner_id, {"status": "available", "checksum_sha256": "0" * 64}
            )

    async def read(self, name):
        home = self._home()
        return None if home is None else home.get(name)

    async def connect(self):
        """A person opens the IDE: it wakes the workspace, or takes its lease
        on the one that runs."""
        if job_workspace_needs_wake(await self._db.get_job(self.owner_id)):
            await self._ide._wake_workspace_to_open_ide(self.owner_id)
            return
        workspace = (await self._row())["context"]["workspace_container"]
        self._connection = IdeAccessLease(
            self._db,
            owner_id=self.owner_id,
            runtime_incarnation=workspace["_runtime_incarnation"],
        )
        await self._connection.open()

    async def disconnect(self, *, minutes_ago):
        if self._connection is not None:
            await self._connection.close()
            self._connection = None
        await self._db.execute(
            "UPDATE workspace_access_leases "
            "SET closed_at=clock_timestamp() - make_interval(mins => $2) "
            "WHERE owner_kind='job' AND owner_id=$1",
            self._w.job_id,
            minutes_ago,
        )

    async def reply(self):
        await person_resumes(
            self._db,
            self._tmp_path,
            self._monkeypatch,
            self._w,
            commands_on=self._commands_on,
        )

    async def pass_(self):
        await self._let_the_pauses_pass()
        if self._wait_starts_over:
            self._wait_starts_over = False
            await self._age_the_wait()
        await self._run(self._tick())

    async def _tick(self):
        """The lifecycle tick's steps for a waiting job, and the release
        worker until its queue is empty."""
        manager = self._manager
        instances = await manager.list_instances()
        await manager.reconcile_idle_waits(instances)
        await manager.continue_restores(instances)
        await manager.queue_idle_releases(instances)
        stop = asyncio.Event()
        worker = asyncio.create_task(self._service.run(stop))
        while self._service._queued and not worker.done():
            await asyncio.sleep(0.01)
        stop.set()
        await worker

    async def settle(self):
        before = None
        for _ in range(10):
            await self.pass_()
            await self._run(self._wakes_that_run())
            await self._run(self._dispatch())
            now = await self._what_moves()
            if self._killed or now == before:
                return
            before = now
        raise AssertionError(f"{self.label} does not come to rest: {now}")

    async def _wakes_that_run(self):
        """The background restores somebody asked for."""
        tasks = list(wake_module._restore_tasks.values())
        await asyncio.gather(*tasks, return_exceptions=True)

    async def _dispatch(self):
        """The dispatcher takes a job that is queued: it wakes its workspace,
        and hands the job to an agent or to a worker."""
        w = self._w
        if (await self._row())["status"] != "paused":
            return
        self._monkeypatch.setattr(w.provisioner, "_in_cluster", True)
        dispatcher = await dispatcher_for(
            self._db, w, self._suspension, self._monkeypatch
        )
        deps = dispatcher.deps
        if self._lane == "stateless":
            deps = dataclasses.replace(
                deps, auto_assign_enabled=False, stateless_worker_enabled=True
            )
        try:
            await dispatch_tests.dispatch_pending_jobs(dependencies=deps)
        finally:
            await deps.state.drain()
        if self._lane == "stateless":
            unit = await worker_unit(self._db, w)
            if unit is not None and unit["state"] == "queued":
                assert await claim_as_a_worker(self._db) is not None

    async def _what_moves(self):
        row = await self._row()
        workspace = row["context"].get("workspace_container") or {}
        unit = await worker_unit(self._db, self._w)
        return (
            row["status"],
            row["assigned_agent_id"],
            workspace.get("status"),
            workspace.get("_runtime_incarnation"),
            workspace.get("_snapshot_restore_required"),
            None if unit is None else unit["state"],
        )

    async def state(self):
        job = await self._db.get_job(self.owner_id)
        view = container_job_lifecycle_view(job)
        if view is None:
            # Nothing is said about a ready workspace. Any other one is made.
            workspace = (await self._row())["context"]["workspace_container"]
            return "awake" if workspace["status"] == "ready" else "waking"
        return {
            "releasing": "going_to_sleep",
            "suspended": "asleep",
            "waking": "waking",
            "wake_held": "needs_attention",
        }[view["state"]]

    async def reason(self):
        view = container_job_lifecycle_view(await self._db.get_job(self.owner_id))
        return None if view is None else view["reason_code"]

    async def work_starts(self):
        return await self._db.fetchval(
            "SELECT count(*) FROM sleep_contract_job_starts WHERE job_id=$1",
            self._w.job_id,
        )

    async def computes_created(self):
        return 1 + len(self._w.restore.created)

    def cut(self, at, then=None):
        self._cut = (at, then)
        self._cut_reached = False

    def cut_reached(self):
        return self._cut_reached

    async def restart(self):
        await wake_module.cancel_background_restores()
        old = self._w.provisioner
        new = ContainerProvisioner()
        for name in (
            "_db",
            "_k8s_available",
            "_namespace",
            "_storage_class",
            "_pvc_enabled",
            "_core_api",
        ):
            setattr(new, name, getattr(old, name))
        stub_plan_inputs(self._monkeypatch, new)
        new._retire_managed_repository_agents = AsyncMock(return_value=True)
        self._begin_a_process(new)
        self._killed = False
        await self._drop_what_the_dead_orchestrator_left()
        self._time_has_passed = True

    async def _drop_what_the_dead_orchestrator_left(self):
        """A release cut off before its settle is dropped by the first pass
        after it got old; the pause after that has passed as well."""
        context = (await self._row())["context"]
        if open_release_of_current_pod(context) is None or (
            idle_release_settle_admitted(context)
        ):
            return
        await self._set_time(
            "context->'idle_release'",
            "jsonb_set(context,'{idle_release,recorded_at}',to_jsonb($2::text))",
            60,
            column="context",
        )
        await self._service.finish_interrupted(self.owner_id)

    async def _let_the_pauses_pass(self):
        """What a dead orchestrator or a failed try left behind has run out:
        leases, claims and retry pauses."""
        if not self._time_has_passed:
            return
        self._time_has_passed = False
        await self._age_the_last_try(60)
        await past_the_open_call(self._db, self._w)
        await self._db.execute(
            "UPDATE managed_repository_workspace_creation_reservations "
            "SET restore_work_claimed_by=NULL, restore_work_claim_expires_at=NULL, "
            "restore_work_next_attempt_at=now() "
            "WHERE owner_kind='job' AND owner_id=$1 AND operation_kind='restore' "
            "AND result_kind='settled' AND restore_work_completed_at IS NULL",
            self._w.job_id,
        )

    def switch(self, on):
        """Off, the tick ends the waits it timed, and enters them again once
        it is on. As long as before passes until the next pass."""
        self._monkeypatch.setenv(
            "CONTAINER_IDLE_RELEASE_ENABLED", "true" if on else "false"
        )
        self._wait_starts_over = on

    def break_sleep(self):
        self._sleep_is_broken = True
        self._w.snapshots.verify_answer = (False, "the archive cannot be read")

    def break_wake(self):
        self._wake_is_broken = True

    def lose_volume(self):
        del self._w.cluster.resources["pvc"]

    def mend(self):
        self._w.snapshots.verify_answer = (True, "ok")
        if self._wake_is_broken and "pod" in self._w.cluster.resources:
            pod_turns_ready(self._w)
        self._sleep_is_broken = self._wake_is_broken = False
        self._time_has_passed = True

    async def _controls(self):
        async def delete_snapshot(*_args, **_kwargs):
            self.storage.archive = None
            return True

        controls = await job_controls_for(
            self._db,
            self._w,
            SimpleNamespace(
                is_available=True,
                delete_snapshot=delete_snapshot,
                delete_blob=AsyncMock(),
            ),
            commands_on=self._commands_on,
        )
        controls.delete_teardown_wait_seconds = 0
        return controls

    async def end(self):
        """Cancel, and the clean-up sweep that follows it."""
        controls = await self._controls()
        await controls.cancel(self.owner_id, job=await self._db.get_job(self.owner_id))
        await self._w.provisioner.reconcile_pending_workspace_creation_reservations()
        await self._w.provisioner.reconcile_pending_workspace_cleanup_intents()

    async def delete(self):
        await self.end()
        controls = await self._controls()
        await controls.delete(
            self.owner_id,
            caller={"id": str(uuid4()), "is_admin": True},
            job=await self._db.get_job(self.owner_id),
        )

    async def left_behind(self):
        found = {
            "compute": bool(self.storage.computes),
            "volume": bool(self.storage.volumes),
            "archive": self.storage.archive is not None,
        }
        return {name for name, there in found.items() if there}


async def job_kind(db, monkeypatch, tmp_path, *, lane, volume, commands_on=False):
    """``commands_on``: with the completion commands of the main deployment;
    they are off by default."""
    for setting in ("WAIT_MINUTES", "MAX_PER_TICK"):
        monkeypatch.delenv(f"CONTAINER_IDLE_RELEASE_{setting}", raising=False)
    w = await waiting_pod_job(db, volume=volume, lane=lane)
    await db.execute(COUNT_WORK_STARTS)
    # A worker takes any unit: none of an earlier test's job may be left.
    await db.execute("DELETE FROM run_queue")
    return JobKind(w, db, monkeypatch, tmp_path, lane=lane, commands_on=commands_on)


# The clean-up of an ended job deletes its volume whether or not its files were
# saved. Asleep, there is no Pod to save them from.
ENDED_JOBS_LOSE_THEIR_VOLUME = {
    "end_while_asleep": "Slice 3, task 5: a volume is deleted before its files are saved"
}


class TestPinnedJobWithoutVolume(SleepContract):
    @pytest_asyncio.fixture
    async def kind(self, db, monkeypatch, tmp_path):
        yield await job_kind(db, monkeypatch, tmp_path, lane="pinned", volume=False)
        await wake_module.cancel_background_restores()


class TestStatelessJobWithoutVolume(SleepContract):
    @pytest_asyncio.fixture
    async def kind(self, db, monkeypatch, tmp_path):
        yield await job_kind(
            db, monkeypatch, tmp_path, lane="stateless", volume=False, commands_on=True
        )
        await wake_module.cancel_background_restores()


class TestPinnedJobOnAVolume(SleepContract):
    gaps = ENDED_JOBS_LOSE_THEIR_VOLUME

    @pytest_asyncio.fixture
    async def kind(self, db, monkeypatch, tmp_path):
        yield await job_kind(db, monkeypatch, tmp_path, lane="pinned", volume=True)
        await wake_module.cancel_background_restores()


class TestStatelessJobOnAVolume(SleepContract):
    gaps = ENDED_JOBS_LOSE_THEIR_VOLUME

    @pytest_asyncio.fixture
    async def kind(self, db, monkeypatch, tmp_path):
        yield await job_kind(
            db, monkeypatch, tmp_path, lane="stateless", volume=True, commands_on=True
        )
        await wake_module.cancel_background_restores()
