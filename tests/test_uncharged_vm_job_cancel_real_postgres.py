"""A person cancels a Job whose VM ran without a charge.

Without durable creation nothing can keep the disk of a cancelled Job under a rule
of its own, so its VM ends as that of a failed one: it is saved first, and goes
with its disk; without a save the disk stays. The database, Cancel, the pass once a
minute, the reaper, Resume and Delete are the real ones.
"""

# ruff: noqa: F811 -- imported pytest fixtures and their parameter names

from __future__ import annotations

import json
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest

from tests import test_job_vm_never_made_real_postgres as never_made
from tests.test_job_end_saves_first_real_postgres import _open_admissions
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

SWITCH = pytest.mark.parametrize("switch", ["false", "true"])


class Agent:
    """The pinned agent, as the orchestrator reaches it. ``stops``: it has put its
    work down when it answers."""

    def __init__(self, job, stops):
        self.job, self.stops, self.asked = job, stops, []

    def __call__(self, **_kwargs):
        return self

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_exc):
        return False

    async def post(self, url, json):
        self.asked.append(url.rpartition("/")[2])
        if self.stops:
            await self.job.agent_is("ready", None)
        return SimpleNamespace(status_code=200 if self.stops else 408)


class Job(DeletedJob):
    stops = True

    def controls(self):
        controls = super().controls()
        recipient = SimpleNamespace(model_dump=lambda **_kwargs: {})
        target = SimpleNamespace(
            recipient=recipient,
            agent={"pod_ip": "10.42.0.7", "pod_port": 8001},
            capabilities=None,
        )
        self.agent = getattr(self, "agent", None) or Agent(self, self.stops)
        controls.dependencies.http_client_factory = self.agent
        controls.dependencies.prepare_pinned_mutation_target = AsyncMock(
            return_value=target
        )
        return controls

    async def agent_is(self, status, works_on):
        """What the agent says with its next heartbeat."""
        await self.db.execute(
            "UPDATE agents SET status=$1,current_job_id=$2", status, works_on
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
        return await never_made.Job.resume(
            SimpleNamespace(
                commands=self.commands,
                db=self.db,
                owner=str(self.owner),
                provisioner=self.controller,
                row=self.row,
            ),
            tmp_path,
        )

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
    await job.agent_is("ready", None)
    await job.puts_its_work_down(status)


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
