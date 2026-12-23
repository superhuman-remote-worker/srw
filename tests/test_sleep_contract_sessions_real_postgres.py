"""The sleep contract for stateless Sessions, without and with a volume.

The rules are in ``tests/sleep_contract.py``. :class:`SessionKind` drives a
Session through the sweeper's step, the release service, the ensure, the message
admission, the SSH gateway route, End and Delete, all production code against
the real schema. The cluster, the snapshot store and the stages that speak SSH
are the fakes of ``test_stateless_idle_release_real_postgres``; here they also
move files, so that a rule can read them back.
"""

import asyncio
from dataclasses import replace
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest_asyncio

from orchestrator.services import session_attention
from orchestrator.services import stateless_session_retirement as protocol
from orchestrator.services.container_idle_release import ContainerIdleReleaseService
from orchestrator.services.container_idle_settings import (
    container_idle_release_max_failures,
)
from orchestrator.services.container_provisioner import ContainerProvisioner
from orchestrator.services.session_provisioner import ensure_session_workspace
from orchestrator.services.session_workspace_view import (
    projected_idle_release,
    session_container_lifecycle,
)
from orchestrator.services.thread_retirement import ThreadRetirementOperations
from orchestrator.services.workspace_suspension import WorkspaceSuspensionService
from shared.run_queue import UNIT_KIND_SESSION_TURN, claim_unit, complete_unit
from tests import test_stateless_end_resume_restore_real_postgres as end_resume
from tests import test_stateless_idle_release_bound_real_postgres as bound
from tests import test_stateless_idle_release_real_postgres as idle
from tests.sleep_contract import SleepContract, SleepKind, Storage
from tests.test_sandbox_workspace_provisioner import stub_plan_inputs

actor = idle.actor
database = idle.database
postgres_url = idle.postgres_url
metadata = idle.metadata

# One row each time the Session's queue row is put in ``queued``, where an
# executor can claim it: read at the commit, because a release's Begin passes
# through ``queued`` inside its transaction.
COUNT_WORK_STARTS = """
CREATE TABLE sleep_contract_work_starts (at timestamptz NOT NULL DEFAULT now());
CREATE FUNCTION sleep_contract_count_work_start() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO public.sleep_contract_work_starts
    SELECT FROM public.run_queue WHERE unit_id = NEW.unit_id AND state = 'queued';
    RETURN NULL;
END $$;
CREATE CONSTRAINT TRIGGER sleep_contract_count_work_start
AFTER UPDATE ON run_queue DEFERRABLE INITIALLY DEFERRED FOR EACH ROW
WHEN (NEW.state = 'queued' AND OLD.state <> 'queued')
EXECUTE FUNCTION sleep_contract_count_work_start();
"""


class Killed(BaseException):
    """The orchestrator is killed here: no ``except Exception`` runs."""


class ObjectsWithFiles(dict):
    """The fake cluster's objects. A claim comes and goes with its files; a Pod
    mounts its claim's, or has its own, which die with it."""

    def __init__(self, objects, storage):
        super().__init__()
        self._storage = storage
        # The claim before the Pod that mounts it.
        for kind in sorted(objects, key=lambda kind: kind == "pod"):
            self[kind] = objects[kind]

    def __setitem__(self, kind, value):
        super().__setitem__(kind, value)
        if kind == "pvc":
            self._storage.volumes[value.metadata.uid] = {}
        elif kind == "pod":
            mounted = end_resume.claim_name_of_the_home(value) is not None
            self._storage.computes[value.metadata.uid] = (
                self._storage.volumes[self["pvc"].metadata.uid] if mounted else {}
            )

    def __delitem__(self, kind):
        uid = self[kind].metadata.uid
        super().__delitem__(kind)
        if kind == "pvc":
            del self._storage.volumes[uid]
        elif kind == "pod":
            del self._storage.computes[uid]


class SessionKind(SleepKind):
    """A stateless Session, over the case of the idle release's own tests."""

    holds = (
        "subagent",
        "queued_message",
        "permission_request",
        "paused_follow_up",
    )

    def __init__(self, case, database, actor, monkeypatch, *, keeps_volume):
        self.label = (
            "Session on a volume" if keeps_volume else "Session without a volume"
        )
        self.owner_id = case.thread_id
        self.keeps_volume = keeps_volume
        self.failures_before_attention = container_idle_release_max_failures()
        self.storage = Storage()
        self._case = case
        self._database = database
        self._actor = actor
        self._monkeypatch = monkeypatch
        self._cut = None
        self._cut_reached = False
        self._killed = False
        self._sleep_is_broken = False
        self._wake_is_broken = False
        self._connection = None
        self._begin_a_process()
        case.cluster.objects = ObjectsWithFiles(case.cluster.objects, self.storage)
        self._save_files_with_the_capture()
        self._stop_at_the_cuts()
        self._wire_the_wake()

    def _begin_a_process(self):
        """What one orchestrator has in memory."""
        self._wakes_asked_for = 0
        self._offers = session_attention.IdleReleaseOffers()
        self._in_flight = session_attention._ReleasesInFlightWatch()

    # --- the fakes: files, cuts and failures ----------------------------------

    def _save_files_with_the_capture(self):
        store = self._case.release_snapshots
        capture = store.capture_vm_snapshot.side_effect
        residents = protocol.retire_stateless_workspace_residents

        async def capture_with_files(*args, **kwargs):
            if self._sleep_is_broken:
                return False
            files = dict(self._home())
            captured = await capture(*args, **kwargs)
            if captured:
                self.storage.archive = files
            return captured

        async def stop_the_residents(*args, **kwargs):
            # With a volume nothing is captured: this is the last step before
            # the settle.
            if self._sleep_is_broken and self.keeps_volume:
                raise protocol.ShellRetirementUnavailable("residents did not stop")
            return await residents(*args, **kwargs)

        store.capture_vm_snapshot = AsyncMock(side_effect=capture_with_files)
        self._monkeypatch.setattr(
            protocol, "retire_stateless_workspace_residents", stop_the_residents
        )

    def _stop_at_the_cuts(self):
        """The database steps between which a sleep can be cut."""
        mark = self._database.mark_stateless_thread_idle_release_process_stage
        stopped = self._database.acknowledge_stateless_thread_shell_retirement
        finish = self._database.finish_stateless_thread_idle_release

        async def mark_after_the_cut(*args, **kwargs):
            await self._reached("before_stop")
            return await mark(*args, **kwargs)

        async def stopped_then_the_cut(*args, **kwargs):
            acknowledged = await stopped(*args, **kwargs)
            await self._reached("after_stop")
            return acknowledged

        async def finish_after_the_cut(*args, **kwargs):
            await self._reached("after_delete")
            return await finish(*args, **kwargs)

        for name, step in (
            ("mark_stateless_thread_idle_release_process_stage", mark_after_the_cut),
            ("acknowledge_stateless_thread_shell_retirement", stopped_then_the_cut),
            ("finish_stateless_thread_idle_release", finish_after_the_cut),
        ):
            self._monkeypatch.setattr(self._database, name, step)

    def _wire_the_wake(self):
        """The current provisioner's new Pod starts, and the current
        suspension's extract unpacks the archive into it."""
        provisioner = self._case.provisioner
        wait_for_ready = ContainerProvisioner._wait_for_ready

        async def start_the_new_pod(*args, **kwargs):
            await self._reached("during_wake")
            if self._wake_is_broken:
                return None
            self._case.cluster.become_ready()
            return await wait_for_ready(provisioner, *args, **kwargs)

        async def extract(*_args, **_kwargs):
            if self.storage.archive is None:
                return False
            self._home().update(self.storage.archive)
            return True

        provisioner._wait_for_ready = start_the_new_pod
        self._case.suspension._extract_snapshot = AsyncMock(side_effect=extract)

    def _home(self):
        """The files of the running Pod, or None."""
        pod = self._case.cluster.objects.get("pod")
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
            self._killed = True

    # --- the Session ----------------------------------------------------------

    async def start_waiting(self, *, minutes):
        await self._run_the_turn()
        await self._database.execute(
            "UPDATE threads SET awaiting_user_since = now() - make_interval(mins => $2), "
            # A release that already began keeps its Session `suspended`.
            "status = CASE WHEN status = 'suspended' THEN status "
            "ELSE 'awaiting_user' END WHERE id = $1::uuid",
            self.owner_id,
            minutes,
        )
        await bound.age_last_failure(self._database, self.owner_id, minutes * 60)
        await self._database.execute("DELETE FROM sleep_contract_work_starts")

    async def _run_the_turn(self):
        """An executor answers what is queued, if anything."""
        async with self._database.acquire() as conn:
            claim = await claim_unit(
                conn,
                unit_kind=UNIT_KIND_SESSION_TURN,
                pod_name=idle.CLAIMANT_POD,
                affinity_grace_seconds=0.0,
            )
            if claim is not None:
                assert (
                    await complete_unit(
                        conn,
                        unit_id=claim.unit_id,
                        lease_token=claim.lease_token,
                        consumed_seq=claim.input_seq,
                    )
                    == "done"
                )

    async def hold(self, name):
        if name == "subagent":
            await self._database.execute(
                "INSERT INTO threads (id, user_id, title, status, kind, "
                "parent_thread_id) VALUES ($1, $2, 'child', 'active', 'subagent', "
                "$3::uuid)",
                uuid4(),
                self._actor["id"],
                self.owner_id,
            )
        elif name == "queued_message":
            await self.reply()
        elif name == "permission_request":
            await self._database.execute(
                "INSERT INTO thread_permission_requests "
                "(thread_id, tool_call_id, tool_name) VALUES ($1::uuid, $2, 'shell')",
                self.owner_id,
                f"call-{uuid4()}",
            )
        elif name == "paused_follow_up":
            await idle.add_paused_follow_up(self._database, self._case, self._actor)
        else:
            raise NotImplementedError(name)

    async def finish(self, name):
        if name == "subagent":
            await self._database.execute(
                "UPDATE threads SET status = 'ended' WHERE parent_thread_id = $1::uuid",
                self.owner_id,
            )
        elif name == "queued_message":
            await self._run_the_turn()
        elif name == "permission_request":
            await self._database.execute(
                "UPDATE thread_permission_requests SET status = 'approved', "
                "decided_at = now(), decided_by = 'person' WHERE thread_id = $1::uuid",
                self.owner_id,
            )
        elif name == "paused_follow_up":
            await self._database.execute(
                "UPDATE thread_submissions SET state = 'removed', content = '' "
                "WHERE thread_id = $1::uuid",
                self.owner_id,
            )
        else:
            raise NotImplementedError(name)

    async def write(self, name, text):
        self._home()[name] = text
        if self.keeps_volume and name not in (self.storage.archive or {}):
            # Saved once, before the installation had volumes.
            self.storage.archive = {**(self.storage.archive or {}), name: text}
            await self._database.merge_thread_snapshot_context(
                self.owner_id,
                {"status": "available", "checksum_sha256": idle.CHECKSUM},
            )

    async def read(self, name):
        home = self._home()
        return None if home is None else home.get(name)

    async def connect(self):
        connection = uuid4().hex
        gateway, scheduled = self._gateway()
        answer = await gateway(connection=connection)
        self._wakes_asked_for += len(scheduled)
        if answer["state"] == "ready":
            self._connection = (connection, answer["lease_id"], answer["binding"])

    async def disconnect(self, *, minutes_ago):
        if self._connection is not None:
            connection, lease_id, binding = self._connection
            self._connection = None
            gateway, _scheduled = self._gateway()
            assert await gateway(
                "close", connection=connection, lease_id=lease_id, binding=binding
            ) == {"closed": True}
        await self._database.execute(
            "UPDATE workspace_access_leases "
            "SET closed_at = clock_timestamp() - make_interval(mins => $2) "
            "WHERE owner_kind = 'thread' AND owner_id = $1::uuid",
            self.owner_id,
            minutes_ago,
        )

    def _gateway(self):
        return idle.ssh_gateway(
            self._database, self._case, self._actor, self._monkeypatch
        )

    async def reply(self):
        _answer, scheduled = await idle.send(self._database, self._case, "go on")
        self._wakes_asked_for += len(scheduled)

    async def pass_(self):
        chosen = []
        await session_attention._submit_idle_stateless_sessions(
            SimpleNamespace(
                store=self._database,
                idle_release_service=lambda: SimpleNamespace(
                    submit_session=chosen.append
                ),
            ),
            default_attention_minutes=session_attention.ATTENTION_SLEEP_MINUTES,
            offers=self._offers,
            in_flight=self._in_flight,
        )
        for thread_id in chosen:
            await self._run(self._case.service.release_session(thread_id))

    async def settle(self):
        # A release still open is finished first; then each wake that was asked
        # for runs its ensure, at once, as on several orchestrators. The ensure
        # is repeated for those wakes and for a queued turn, whose executor
        # asks for the workspace; for nothing else.
        await self.pass_()
        asked, self._wakes_asked_for = self._wakes_asked_for, 0
        await asyncio.gather(*(self._run(self._ensure()) for _ in range(asked)))
        turn = await idle.queue_state(self._database, self._case)
        if asked or turn == "queued":
            await self._run(end_resume.ensure_passes(self._case, self._database))

    async def _ensure(self):
        await ensure_session_workspace(
            self.owner_id,
            db=self._database,
            provisioner=self._case.provisioner,
            suspension=self._case.suspension,
        )

    async def state(self):
        thread = await self._database.get_thread(self.owner_id)
        lifecycle = session_container_lifecycle(thread)
        if lifecycle is None:
            # Nothing is said about a ready workspace. Any other one is made.
            status = metadata(thread)["workspace_container"]["status"]
            return "awake" if status == "ready" else "waking"
        if lifecycle["state"] == "suspended":
            pending = projected_idle_release(thread, metadata(thread)) is not None
            return "going_to_sleep" if pending else "asleep"
        return {"release_held": "needs_attention", "waking": "waking"}[
            lifecycle["state"]
        ]

    async def reason(self):
        lifecycle = session_container_lifecycle(
            await self._database.get_thread(self.owner_id)
        )
        return None if lifecycle is None else lifecycle["reason_code"]

    async def work_starts(self):
        return await self._database.fetchval(
            "SELECT count(*) FROM sleep_contract_work_starts"
        )

    async def computes_created(self):
        return self._case.cluster.pod_create_calls

    def cut(self, at, then=None):
        self._cut = (at, then)
        self._cut_reached = False

    def cut_reached(self):
        return self._cut_reached

    async def restart(self):
        case = self._case
        provisioner = ContainerProvisioner()
        for name in (
            "_db",
            "_k8s_available",
            "_namespace",
            "_storage_class",
            "_pvc_enabled",
            "_core_api",
            "_snapshot_service",
        ):
            setattr(provisioner, name, getattr(case.provisioner, name))
        stub_plan_inputs(self._monkeypatch, provisioner)
        provisioner._retire_managed_repository_agents = AsyncMock(return_value=True)
        suspension = WorkspaceSuspensionService()
        suspension.connect(self._database, case.snapshots, provisioner)
        case.provisioner = provisioner
        case.suspension = suspension
        case.dependencies = replace(
            case.dependencies,
            container_provisioner=provisioner,
            workspace_suspension_service=suspension,
        )
        case.service = ContainerIdleReleaseService(
            db=self._database,
            provisioner=provisioner,
            snapshot_service=case.release_snapshots,
            suspension=suspension,
            session_retirement=lambda: ThreadRetirementOperations(case.dependencies),
        )
        self._killed = False
        self._begin_a_process()
        self._wire_the_wake()

    def switch(self, on):
        self._monkeypatch.setenv(
            "CONTAINER_IDLE_RELEASE_ENABLED", "true" if on else "false"
        )

    def break_sleep(self):
        self._sleep_is_broken = True

    def break_wake(self):
        self._wake_is_broken = True

    def lose_volume(self):
        del self._case.cluster.objects["pvc"]

    def mend(self):
        self._sleep_is_broken = self._wake_is_broken = False

    async def end(self):
        await idle.end_or_delete(self._database, self._case, permanent=False)

    async def delete(self):
        async def delete_snapshot(*_args, **_kwargs):
            self.storage.archive = None
            return True

        self._case.dependencies = replace(
            self._case.dependencies,
            snapshot_service=SimpleNamespace(
                is_available=True, delete_snapshot=delete_snapshot
            ),
        )
        # Forced: a message may still wait for the workspace.
        await idle.end_or_delete(self._database, self._case, permanent=True, force=True)

    async def left_behind(self):
        found = {
            "compute": bool(self.storage.computes),
            "volume": bool(self.storage.volumes),
            "archive": self.storage.archive is not None,
        }
        return {name for name, there in found.items() if there}


async def session_kind(database, actor, monkeypatch, *, pvc_enabled):
    monkeypatch.delenv("CONTAINER_IDLE_RELEASE_MAX_FAILURES", raising=False)
    monkeypatch.delenv("CONTAINER_IDLE_RELEASE_MAX_PER_TICK", raising=False)
    case = await idle.idle_case(database, actor, monkeypatch, pvc_enabled=pvc_enabled)
    await database.execute(COUNT_WORK_STARTS)
    return SessionKind(case, database, actor, monkeypatch, keeps_volume=pvc_enabled)


class TestSessionWithoutVolume(SleepContract):
    @pytest_asyncio.fixture
    async def kind(self, database, actor, monkeypatch):
        return await session_kind(database, actor, monkeypatch, pvc_enabled=False)


class TestSessionOnAVolume(SleepContract):
    gaps = {
        **dict.fromkeys(
            (
                "a_waiting_workspace_falls_asleep",
                "unfinished_work_keeps_it_awake",
                "the_clock_starts_at_the_last_access",
                "files_survive",
                "a_reply_before_the_stop_wins",
                "a_reply_after_the_stop_is_kept",
                "opening_wakes_without_work",
                "a_reply_wakes_and_work_goes_on",
                "two_wakes_make_one_compute",
                "a_restart_during_sleep_loses_nothing",
                "a_restart_during_wake_loses_nothing",
                "a_failed_sleep_is_visible_and_loses_nothing",
                "a_failed_wake_leaves_it_asleep",
                "end_while_asleep",
                "delete_while_asleep",
                "switched_off_it_still_wakes",
            ),
            "Slice 2, task 4: the idle release leaves volumes out",
        ),
        "a_missing_volume_stops_the_wake": (
            "Slice 2, task 5: a wake does not check for a missing volume"
        ),
    }

    @pytest_asyncio.fixture
    async def kind(self, database, actor, monkeypatch):
        return await session_kind(database, actor, monkeypatch, pvc_enabled=True)
