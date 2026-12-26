"""A person cancels a Job whose VM ran without a charge.

Without durable creation nothing can keep the disk of a cancelled Job under a rule
of its own, so its VM ends as that of a failed one: it is saved first, and goes
with its disk; without a save the disk stays. The database, Cancel, the pass once a
minute, the reaper, Resume and Delete are the real ones.
"""

# ruff: noqa: F811 -- imported pytest fixtures and their parameter names

from __future__ import annotations

import asyncio
import functools
import json
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import UUID, uuid4

import pytest

from orchestrator.services import job_mutation_controls
from orchestrator.services.job_vm_final_save import OTHER_WRITERS_SQL
from orchestrator.services.vm_provisioning_cleanup import VM_CLEANUP_IS_OPEN
from orchestrator.services.vm_workspace_recovery_store import CHILD_IN_JOB_VM_SQL
from shared.workspace_contract import (
    WORKSPACE_DISPATCH_AUTHORITY_CONTEXT_KEY,
    build_workspace_contract,
)
from shared.worker_queue import claim_worker_batch

from tests import test_job_vm_never_made_real_postgres as never_made
from tests.test_job_end_saves_first_real_postgres import _open_admissions, _unchecked
from tests.test_job_vm_final_save_real_postgres import _context
from tests.test_uncharged_vm_job_delete_real_postgres import (
    COMMANDS,
    DELETED,
    LANES,
    Job as DeletedJob,
    _schema_applied,  # noqa: F401
    controller_settings,  # noqa: F401
    db,  # noqa: F401
    no_wait,  # noqa: F401
    pg_dsn,  # noqa: F401
    postgres_db_fixture,  # noqa: F401
    profiled_idle_image_policy,  # noqa: F401
)
from tests.test_ended_vm_job_release_real_postgres import _working_job
from tests.test_vm_workspace_recovery_real_postgres import prepare_checkpoint_rows

SWITCH = pytest.mark.parametrize("switch", ["false", "true"])


class Agents:
    """The pinned agents, as the orchestrator reaches them. One has put its work
    down when it answers, unless the Job says ``stops = False`` or it ``hangs``."""

    def __init__(self, job):
        self.job, self.asked, self.told, self.hangs = job, [], [], set()

    def __call__(self, **_kwargs):
        return self

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_exc):
        return False

    async def target(self, *, agent_id, job_id, **_kwargs):
        """As ``prepare_pinned_job_mutation_target``: only one that says it works."""
        if not await self.job.db.fetchval(
            "SELECT status='working' AND current_job_id=$2 FROM agents WHERE id=$1",
            UUID(agent_id),
            UUID(job_id),
        ):
            return None
        return SimpleNamespace(
            recipient=SimpleNamespace(model_dump=lambda **_kwargs: {}),
            agent={"pod_ip": agent_id, "pod_port": 8001},
            capabilities=None,
        )

    async def post(self, url, json):
        agent = url.removeprefix("http://").partition(":")[0]
        self.asked.append(url.rpartition("/")[2])
        self.told.append(agent)
        stops = self.job.stops and agent not in self.hangs
        if stops:
            await self.job.agent_is("ready", None, agent)
        return SimpleNamespace(status_code=200 if stops else 408)


class Job(DeletedJob):
    stops = True

    def controls(self):
        controls = super().controls()
        self.agent = getattr(self, "agent", None) or Agents(self)
        controls.dependencies.http_client_factory = self.agent
        controls.dependencies.prepare_pinned_mutation_target = self.agent.target
        return controls

    async def agent_is(self, status, works_on, agent=None):
        """What the agent says with its next heartbeat."""
        await self.db.execute(
            "UPDATE agents SET status=$1,current_job_id=$2 WHERE id=$3",
            status,
            works_on,
            UUID(str(agent or self.executor["agent_id"])),
        )

    async def is_working(self):
        """The Job goes on, and whoever works on it says so."""
        if "agent_id" in self.executor:
            await self.agent_is("working", self.owner)

    async def worker_stops(self):
        if token := self.executor.get("lease_token"):
            await self.db.execute(
                "UPDATE run_queue SET state='done' WHERE unit_id=$1 AND lease_token=$2",
                self.owner,
                token,
            )

    async def cancel(self):
        answer = await self.controls().cancel(str(self.owner), job=await self.row())
        return answer["status"]

    async def resume(self, tmp_path):
        """The real Resume."""
        job = SimpleNamespace(
            commands=self.commands,
            db=self.db,
            owner=str(self.owner),
            provisioner=self.controller,
            row=self.row,
        )
        job.resume_controls = functools.partial(never_made.Job.resume_controls, job)
        return await never_made.Job.resume(job, tmp_path)

    async def how_it_ended(self):
        """What is left of its VM, whoever ended the Job."""
        context = await _context(self.db, self.owner)
        vm = context["vm"]
        return {
            "record": (vm["status"], vm.get("rootdisk")),
            "vm": self.controller.vm_present,
            "disk": self.controller.disk_present,
            "deletes": self.controller.deletes,
            "saves": self.store.saves,
            "open": await _open_admissions(self.db, self.owner),
            "left": sorted(key for key in context if key.startswith("_job_terminal")),
        }


async def _job(db, monkeypatch, tmp_path, lane, commands=False, switch="false"):
    monkeypatch.setenv("VM_JOB_CANCEL_RETENTION_ENABLED", switch)
    # Whatever another Job still waits for: the worker takes this one.
    await db.execute("DELETE FROM run_queue")
    job = Job(
        db, monkeypatch, *await _working_job(db, tmp_path, lane), commands=commands
    )
    await job.is_working()
    return job


async def _waits(job, status):
    if "agent_id" in job.executor:
        await job.agent_is("ready", None)
    await job.puts_its_work_down(status)
    await _its_claim_is_old(job)


async def _its_claim_is_old(job):
    """Its agent has said a few times since what it does."""
    await job.db.execute(
        "UPDATE jobs SET context=jsonb_set(context,ARRAY[$2::text,'lease_expires_at'],"
        "to_jsonb(clock_timestamp())) WHERE id=$1 AND context->$2 ? 'lease_expires_at'",
        job.owner,
        WORKSPACE_DISPATCH_AUTHORITY_CONTEXT_KEY,
    )


async def _child(job, lane, record="flag"):
    """A child that works in the VM of the Job, claimed by an executor of its own.
    It says so (``flag``), or has a copy of the record of that VM, as older versions
    wrote it."""
    context = {
        "_workspace_contract": build_workspace_contract(
            {"workspace": {"backend": "vm"}}
        ).to_context()
    }
    if record == "flag":
        context["inherits_parent_workspace"] = True
    else:
        context["vm"] = (await _context(job.db, job.owner))["vm"]
    child = await job.db.fetchval(
        "INSERT INTO jobs(description,status,execution_lane,parent_job_id,context,"
        "config_override) VALUES('child','created',$1,$2,$3::jsonb,"
        '\'{"workspace":{"backend":"vm"}}\') RETURNING id',
        lane,
        job.owner,
        json.dumps(context),
    )
    if lane == "pinned":
        agent = await job.db.fetchval(
            "INSERT INTO agents(config_name,hostname,status) "
            "VALUES('worker_base','child-agent','ready') RETURNING id"
        )
        assert await job.db.claim_job_for_agent(str(child), str(agent))
        await job.agent_is("working", child, agent)
        return child, str(agent)
    admitted, _ = await job.db.admit_stateless_worker_job(
        str(child), fair_key=None, priority=0, allow_vm_workspace=True
    )
    assert admitted
    claim = await claim_worker_batch(
        job.db, pod_name="child-worker", affinity_grace_seconds=0
    )
    assert claim is not None and claim.unit_id == child
    return child, None


async def _child_stops(job, child, agent):
    if agent is not None:
        await job.agent_is("ready", None, agent)
    await job.db.execute("UPDATE run_queue SET state='done' WHERE unit_id=$1", child)


SAVED = {
    "record": ("deleted", None),
    "vm": False,
    "disk": False,
    "deletes": [{"purge_disk": True}],
    "saves": ["strict"],
    "open": [],
    "left": [],
}


@pytest.mark.asyncio
@SWITCH
@COMMANDS
@LANES
@pytest.mark.parametrize("status", ["processing", "paused", "pending_review"])
async def test_the_first_click_cancels_it(
    db, monkeypatch, tmp_path, status, lane, commands, switch
):
    """And its VM is saved, and goes with its disk."""
    job = await _job(db, monkeypatch, tmp_path, lane, commands, switch)
    if status != "processing":
        await _waits(job, status)

    assert await job.cancel() == "cancelled"

    assert (await job.row())["status"] == "cancelled"
    assert job.controller.vm_present
    # Its agent is told, as with a charge. A worker of the pool sees it itself.
    works = status == "processing"
    assert job.agent.asked == ["cancel"] * (works and lane == "pinned")
    await job.worker_stops()
    await job.minutes()
    assert await job.how_it_ended() == SAVED


@pytest.mark.asyncio
@COMMANDS
@LANES
async def test_no_vm_is_taken_while_somebody_works_in_it(
    db, monkeypatch, tmp_path, lane, commands
):
    """Nothing is saved, counted or deleted until the worker has stopped."""
    monkeypatch.setattr(Job, "stops", False)
    job = await _job(db, monkeypatch, tmp_path, lane, commands)
    assert await job.cancel() == "cancelled"

    await job.minutes(7)

    assert job.controller.vm_present and job.store.saves == []
    vm = (await _context(db, job.owner))["vm"]
    assert vm["status"] == "ready" and not vm.get("snapshot_attempts")
    assert await _open_admissions(db, job.owner) == []

    if lane == "pinned":
        await job.agent_is("ready", None)
    await job.worker_stops()
    await job.minutes()

    assert await job.how_it_ended() == SAVED


@pytest.mark.asyncio
async def test_an_agent_that_has_just_taken_the_job_holds_the_vm_too(
    db, monkeypatch, tmp_path
):
    """Its first heartbeat with the Job in it is still to come."""
    monkeypatch.setattr(Job, "stops", False)
    job = await _job(db, monkeypatch, tmp_path, "pinned")
    await job.agent_is("ready", None)
    assert await job.cancel() == "cancelled"

    await job.minutes()

    assert job.controller.vm_present and job.store.saves == []

    await job.agent_is("ready", None)
    await job.minutes()

    assert await job.how_it_ended() == SAVED


@pytest.mark.asyncio
async def test_an_agent_that_died_does_not_hold_the_vm(db, monkeypatch, tmp_path):
    monkeypatch.setattr(Job, "stops", False)
    job = await _job(db, monkeypatch, tmp_path, "pinned")
    assert await job.cancel() == "cancelled"
    await job.agent_is("offline", job.owner)

    await job.minutes()

    assert await job.how_it_ended() == SAVED


@pytest.mark.asyncio
@pytest.mark.parametrize("by", ["pause", "park"])
@pytest.mark.parametrize("now", ["still_works", "has_another_job"])
async def test_an_agent_whose_job_was_paused_at_once_holds_the_vm_too(
    db, monkeypatch, tmp_path, now, by
):
    """The row does not name it any more. Its claim does."""
    monkeypatch.setattr(Job, "stops", False)
    job = await _job(db, monkeypatch, tmp_path, "pinned")
    await job.agent_is("ready", None)
    if by == "pause":
        paused = await job.controls().pause(str(job.owner), job=await job.row())
        assert paused["status"] == "paused"
    else:
        assert await db.pause_job(str(job.owner))
    assert (await job.row())["assigned_agent_id"] is None
    agent = job.executor["agent_id"]
    if now == "has_another_job":
        other = await db.fetchval(
            "INSERT INTO jobs(description,status,execution_lane) "
            "VALUES('other','created','pinned') RETURNING id"
        )
        assert await db.claim_job_for_agent(str(other), agent)
    assert await job.cancel() == "cancelled"

    works_on = await db.fetchval(
        "SELECT current_job_id FROM agents WHERE id=$1", UUID(agent)
    )
    assert works_on == (job.owner if now == "still_works" else None)
    await job.minutes()
    if now == "still_works":
        assert job.controller.vm_present and job.store.saves == []
        await job.agent_is("ready", None)
        await job.minutes()
    assert await job.how_it_ended() == SAVED


# --- a child works in the VM -------------------------------------------------


@pytest.mark.asyncio
@COMMANDS
@pytest.mark.parametrize(
    ("lane", "child_lane", "record"),
    [
        ("pinned", "pinned", "flag"),
        ("pinned", "pinned", "copy"),
        ("stateless", "pinned", "flag"),
        ("stateless", "stateless", "flag"),
    ],
)
@pytest.mark.parametrize("first", ["parent", "child"])
async def test_no_vm_is_taken_while_the_worker_of_a_child_works_in_it(
    db, monkeypatch, tmp_path, first, lane, child_lane, record, commands
):
    """The Cancel ends the child too. Who works on it learns of that later."""
    settles = (
        job_mutation_controls.JobControlOperations.wait_for_stateless_cancel_settle
    )
    monkeypatch.setattr(
        job_mutation_controls.JobControlOperations,
        "wait_for_stateless_cancel_settle",
        lambda self, job_id, **_: settles(self, job_id, timeout_seconds=0),
    )
    job = await _job(db, monkeypatch, tmp_path, lane, commands)
    child, agent = await _child(job, child_lane, record)
    job.controls()
    job.agent.hangs.add(agent)
    if first == "child":
        # The parent ended by itself, and a person cancels what is left.
        await job.ends("failed")
        if lane == "pinned":
            await job.agent_is("ready", None)
        if child_lane == "pinned":
            row = await db.get_job(str(child))
            await job.controls().cancel(str(child), job=row)
        else:
            assert (await db.cancel_stateless_job(str(child)))[0]
    else:
        assert await job.cancel() == "cancelled"
        await job.worker_stops()

    await job.minutes(7)

    assert (await db.get_job(str(child)))["status"] == "cancelled"
    assert job.controller.vm_present and job.store.saves == []
    assert await _open_admissions(db, job.owner) == []
    if child_lane == "pinned":
        # Without its row nobody would know of its agent.
        parent, job.owner = job.owner, child
        assert await job.delete() == (503, "vm_in_use")
        assert (await job.row())["status"] == "cancelled"
        job.owner = parent

    await _child_stops(job, child, agent)
    await job.minutes()

    assert await job.how_it_ended() == SAVED


@pytest.mark.asyncio
async def test_a_child_that_has_just_been_taken_holds_the_vm_too(
    db, monkeypatch, tmp_path
):
    job = await _job(db, monkeypatch, tmp_path, "pinned")
    child, agent = await _child(job, "pinned")
    job.controls()
    job.agent.hangs.add(agent)
    await job.agent_is("ready", None, agent)
    assert await job.cancel() == "cancelled"

    await job.minutes()

    assert job.controller.vm_present and job.store.saves == []
    await _child_stops(job, child, agent)
    await job.minutes()
    assert await job.how_it_ended() == SAVED


def test_a_child_in_the_vm_is_the_same_for_the_save():
    """``OTHER_WRITERS_SQL`` asks whether one runs, the other who has not stopped."""
    assert " ".join(CHILD_IN_JOB_VM_SQL.split()) in " ".join(OTHER_WRITERS_SQL.split())


# --- a Resume right after the Cancel -----------------------------------------


@pytest.mark.asyncio
@COMMANDS
@pytest.mark.parametrize("who", ["its_agent", "agent_of_a_child"])
@pytest.mark.parametrize("minutes", [0, 3])
async def test_a_resume_waits_for_the_agent(
    db, monkeypatch, tmp_path, minutes, who, commands
):
    """Its own, and that of a child that the Cancel has reached already. Nothing
    is changed meanwhile, and the Resume is taken when the agent has stopped."""
    job = await _job(db, monkeypatch, tmp_path, "pinned", commands)
    await prepare_checkpoint_rows(db, job.owner, checkpoint_count=2)
    agent, child = job.executor["agent_id"], None
    if who == "agent_of_a_child":
        child, agent = await _child(job, "pinned")
    job.controls()
    job.agent.hangs.add(agent)
    assert await job.cancel() == "cancelled"
    if child is not None:
        assert await job.controls().cascade_cancel_to_children(str(job.owner)) is False
    await job.minutes(minutes)
    before = await job.as_it_is()

    for _ in range(2):
        assert await job.resume(tmp_path) == (
            409,
            VM_CLEANUP_IS_OPEN,
        )
        assert not await db.queue_job_for_resume(str(child or job.owner))
        assert await job.as_it_is() == before

    await job.agent_is("ready", None, agent)

    # No other agent is free just now.
    monkeypatch.setattr(db, "list_agents", AsyncMock(return_value=[]))
    assert (await job.resume(tmp_path))[0] == 200
    assert (await job.row())["status"] == "paused"
    assert job.controller.vm_present
    assert await db.claim_job_for_agent(str(job.owner), agent)


@pytest.mark.asyncio
@COMMANDS
@LANES
@pytest.mark.parametrize("minutes", [0, 2])
@pytest.mark.parametrize("gave_up", [False, True])
async def test_a_job_whose_first_vm_was_never_made_goes_on(
    db, monkeypatch, tmp_path, gave_up, minutes, lane, commands
):
    job = await never_made._job(db, monkeypatch, "nothing", lane)
    job.commands = commands
    repaired = job.breaks("vm")
    if gave_up:
        await job.fails_to_start()
    else:
        assert not await job.start()
    assert await job.cancel() == "cancelled"
    for _ in range(minutes):
        await job.background()
    repaired()
    if lane == "stateless" and not minutes:
        # There the pass once a minute finishes a Cancel.
        assert (await job.resume(tmp_path))[0] == 409
        await job.background()

    await never_made._goes_on(job, "resume", tmp_path, "nothing", None)


# --- an agent that does not stop ---------------------------------------------


@pytest.mark.asyncio
@pytest.mark.parametrize("who", ["its_agent", "its_agent_just_began", "a_child"])
async def test_an_agent_that_hangs_is_told_again(db, monkeypatch, tmp_path, who):
    """But not before its answer to the time before is over."""
    clock = [1000.0]
    job = await _job(db, monkeypatch, tmp_path, "pinned")
    child, agent = None, job.executor["agent_id"]
    if who == "a_child":
        child, agent = await _child(job, "pinned")
    controls = job.controls()
    job.agent.hangs.add(agent)
    if who == "its_agent_just_began":
        await job.agent_is("ready", None)
    assert await job.cancel() == "cancelled"
    first = [] if who == "its_agent_just_began" else [agent]
    if child is None:
        assert job.agent.told == first
    await job.agent_is("working", child or job.owner, agent)
    monkeypatch.setattr(
        job_mutation_controls,
        "time",
        SimpleNamespace(monotonic=lambda: clock[0], time=lambda: clock[0]),
    )

    told = []
    for _ in range(7):
        await controls.reconcile_terminal_vm_cleanups()
        told.append(job.agent.told.count(agent) - len(first))
        clock[0] += 60

    # That of a child is told by the first pass, which ends the child.
    assert told == ([0] * 4 + [1] * 3 if child else [0] * 3 + [1] * 3 + [2])
    assert job.controller.vm_present and job.store.saves == []

    # What it does then is what every agent does that was told: it stops.
    job.agent.hangs.clear()
    clock[0] += 120
    await controls.reconcile_terminal_vm_cleanups()
    assert await db.fetchval(
        "SELECT status='ready' FROM agents WHERE id=$1", UUID(agent)
    )
    await job.minutes()
    assert await job.how_it_ended() == SAVED


@pytest.mark.asyncio
@LANES
async def test_the_agent_of_a_child_is_told_again_when_the_parent_ended_by_itself(
    db, monkeypatch, tmp_path, lane
):
    """Nobody cancels the parent, and the reaper just leaves its VM."""
    clock = [1000.0]
    job = await _job(db, monkeypatch, tmp_path, lane)
    child, agent = await _child(job, "pinned")
    controls = job.controls()
    job.agent.hangs.add(agent)
    await job.ends("completed")
    if lane == "pinned":
        await job.agent_is("ready", None)
    await controls.cancel(str(child), job=await db.get_job(str(child)))
    assert job.agent.told == [agent]
    monkeypatch.setattr(
        job_mutation_controls,
        "time",
        SimpleNamespace(monotonic=lambda: clock[0], time=lambda: clock[0]),
    )

    told = []
    for _ in range(7):
        await controls.reconcile_terminal_vm_cleanups()
        await job.reconciler.tick()
        told.append(len(job.agent.told) - 1)
        clock[0] += 60

    assert told == [0] * 3 + [1] * 3 + [2]
    assert job.controller.vm_present and job.store.saves == []
    job.agent.hangs.clear()
    clock[0] += 120
    await controls.reconcile_terminal_vm_cleanups()
    await job.minutes()
    assert await job.how_it_ended() == SAVED
    # Nobody is left to be told.
    before = list(job.agent.told)
    clock[0] += 1000
    await controls.reconcile_terminal_vm_cleanups()
    assert job.agent.told == before and controls._agents_told == {}


@pytest.mark.asyncio
@pytest.mark.parametrize("vm", ["none", "deleted"])
async def test_an_agent_that_holds_no_vm_is_not_told_again(
    db, monkeypatch, tmp_path, vm
):
    job = await _job(db, monkeypatch, tmp_path, "pinned")
    job.controls()
    job.agent.hangs.add(job.executor["agent_id"])
    assert await job.cancel() == "cancelled"
    [held] = await db.agents_that_hold_a_cancelled_vm()
    assert dict(held) == {
        "agent_id": job.executor["agent_id"],
        "job_id": str(job.owner),
    }
    await _unchecked(
        db,
        "UPDATE jobs SET context=CASE $2 WHEN 'none' THEN context-'vm' "
        "ELSE jsonb_set(context,'{vm,status}','\"deleted\"') END WHERE id=$1",
        job.owner,
        vm,
    )

    assert await db.agents_that_hold_a_cancelled_vm() == []


@pytest.mark.asyncio
async def test_a_cancel_locks_the_agent_before_its_job(db, monkeypatch, tmp_path):
    """As a claim and a heartbeat do. The other way round two of them wait for
    each other, and PostgreSQL ends one."""
    job = await _job(db, monkeypatch, tmp_path, "pinned")
    async with db.acquire() as other:
        async with other.transaction():
            await other.execute("SELECT 1 FROM agents FOR UPDATE")
            cancel = asyncio.create_task(
                db.linearize_pinned_cancel(str(job.owner), expected_status="processing")
            )
            while not await db.fetchval(
                "SELECT count(*) FROM pg_stat_activity WHERE wait_event_type='Lock' "
                "AND datname=current_database()"
            ):
                assert not cancel.done()
                await asyncio.sleep(0)
            await other.execute(
                "SELECT 1 FROM jobs WHERE id=$1 FOR UPDATE NOWAIT", job.owner
            )
    assert await cancel is True


# --- the end is that of a failed Job -----------------------------------------


def _nothing_wrong(_job):
    pass


def _store_is_down(job):
    job.store.works = False


def _vm_is_silent(job):
    job.store.works = False
    job.manager._tcp_probe = AsyncMock(return_value=False)


def _disk_goes_with_the_vm(job):
    job.store.works = False
    job.controller.owns_disk = True


def _no_store(job):
    job.store.is_available = False


@pytest.mark.asyncio
@COMMANDS
@LANES
@pytest.mark.parametrize("then", ["resume", "delete"])
@pytest.mark.parametrize(
    "wrong",
    [
        _nothing_wrong,
        _store_is_down,
        _vm_is_silent,
        _disk_goes_with_the_vm,
        _no_store,
    ],
)
async def test_the_vm_ends_as_that_of_a_failed_job(
    db, monkeypatch, tmp_path, wrong, then, lane, commands
):
    ended, went_on = [], []
    for end in ("failed", "cancelled"):
        job = await _job(db, monkeypatch, tmp_path / end, lane, commands)
        await _waits(job, "paused")
        wrong(job)
        if end == "failed":
            await job.puts_its_work_down("failed")
        else:
            assert await job.cancel() == "cancelled"
        await job.minutes(8)

        left = await job.how_it_ended()
        # How often a silent VM is asked depends on who asks, and a Cancel that
        # still has to clean up says so. What becomes of the VM does not.
        assert left.pop("saves") or wrong in (_vm_is_silent, _no_store)
        assert not left.pop("left") or left["vm"]
        ended.append(left)
        if then == "delete":
            assert await job.delete() == DELETED
            await job.is_gone()
            continue
        # Its agent has another Job or is gone by then.
        if lane == "pinned":
            await job.agent_is("offline", None)
        went_on.append(await job.resume(tmp_path))
        context = await _context(db, job.owner)
        old = context.get("last_vm") or context["vm"]
        went_on.append(
            (
                (await job.row())["status"],
                "vm" in context,
                old["status"],
                old.get("rootdisk"),
                job.controller.disk_present,
            )
        )

    assert ended[0] == ended[1]
    assert went_on[:2] == went_on[2:]


# --- what is there already ---------------------------------------------------


@pytest.mark.asyncio
@COMMANDS
@pytest.mark.parametrize("settled", [False, True])
async def test_a_job_that_was_cancelled_before_comes_free(
    db, monkeypatch, tmp_path, commands, settled
):
    """An older version cancelled it, and its VM runs on since."""
    job = await _job(db, monkeypatch, tmp_path, "stateless", commands)
    await job.puts_its_work_down("paused")
    assert (await db.cancel_stateless_job(str(job.owner)))[0]
    if settled:
        await db.execute(
            "UPDATE jobs SET context=context-'_stateless_cancel_cleanup_pending' "
            "WHERE id=$1",
            job.owner,
        )

    await job.minutes()

    assert await job.how_it_ended() == SAVED


@pytest.mark.asyncio
@LANES
async def test_the_children_of_a_cancelled_job_come_free(
    db, monkeypatch, tmp_path, lane
):
    """A child that works in a VM of its own."""
    parent = await db_parent(db)
    job = await _job(db, monkeypatch, tmp_path, lane)
    await db.execute("UPDATE jobs SET parent_job_id=$2 WHERE id=$1", job.owner, parent)

    assert await job.controls().cascade_cancel_to_children(str(parent)) is (
        lane == "pinned"
    )

    assert (await job.row())["status"] == "cancelled"
    await job.worker_stops()
    await job.minutes()
    assert await job.how_it_ended() == SAVED


async def db_parent(db):
    parent = uuid4()
    await db.execute(
        "INSERT INTO jobs(id,description,status,context) VALUES($1,'parent','created',$2)",
        parent,
        json.dumps({}),
    )
    return parent
