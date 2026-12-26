"""With completion commands off an ended VM Job saves first and frees its VM.

On real PostgreSQL. The Jobs are upgraded, claimed and ended by the code that
does it in the product. The VM controller, Kubernetes, SSH and the snapshot
store are faked.
"""
# ruff: noqa: F811 -- imported pytest fixtures and their parameter names

from __future__ import annotations

import itertools
import json
import time
from contextlib import suppress
from datetime import timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch
from uuid import UUID, uuid4

import pytest
from fastapi import HTTPException

from orchestrator import main
from orchestrator.schemas.job_runtime import JobCompleteRequest
from orchestrator.services import completion_effects
from orchestrator.services import container_provisioner as container_module
from orchestrator.services import job_mutation_controls
from orchestrator.services import vm_legacy_completion_cleanup as legacy
from orchestrator.services import vm_provisioner as vm_provisioner_module
from orchestrator.services.completion_teardown_replay import (
    legacy_completion_cleanup_identity,
)
from orchestrator.services.vm_provisioner import (
    VMTeardownIdentity,
    VMTeardownUnproven,
)
from orchestrator.services.vm_workspace_recovery_store import (
    VMWorkspaceRecoveryStore,
    acquire_vm_cleanup_permit,
)
from shared.run_queue import complete_unit
from shared.worker_queue import claim_worker_batch
from shared.workspace_contract import build_workspace_contract
from tests import b08_completion_helpers as b08_helpers
from tests import test_vm_upgrade_lane_real_postgres as upgrade
from tests._vm_job_delete import the_row_may_go
from tests.test_job_completion_endpoint_wrapper import (
    _patch_normal_route_dependencies,
)
from tests.test_job_end_saves_first_real_postgres import (
    RELEASE,
    Containers,
    Killed,
    _admissions,
    _archive_route,
    _command,
    _container_context,
    _critic,
    _finalize,
    _minutes_pass,
    _open_admissions,
    _unchecked,
)
from tests.test_job_vm_final_save_real_postgres import (
    _context,
    _controls,
    _start,
    _ticks,
)
from tests.test_vm_lifecycle_cleanup_real_postgres import (
    ControllerFake,
    _vm,
    _schema_applied,  # noqa: F401
    controller_settings,  # noqa: F401
    db,  # noqa: F401
    pg_dsn,  # noqa: F401
    postgres_db_fixture,  # noqa: F401
    profiled_idle_image_policy,  # noqa: F401
)
from tests.test_vm_workspace_recovery_real_postgres import (
    checkpoint_row_counts,
    prepare_checkpoint_rows,
)

BROAD = "completion_workspace_teardown"
UNDELIVERED = (
    "UPDATE jobs SET status='cancelled',"
    "completion_outcome_kind='blocked_undelivered' WHERE id=$1"
)
PURGE = {"purge_disk": True}
SHAPES = ["stateless", "stateless_upgraded", "pinned", "pinned_upgraded"]


async def _working_job(db, tmp_path, shape):
    """A Job that works in its VM, claimed by its executor."""
    lane = shape.partition("_")[0]
    if shape.endswith("upgraded"):
        owner = await upgrade._waiting_job(db, lane=lane)
        await upgrade._operations(
            db, tmp_path, commands_enabled=False
        ).upgrade_job_to_vm_internal(str(owner))
    else:
        owner = await db.fetchval(
            "INSERT INTO jobs(description,status,execution_lane,context,config_override)"
            " VALUES('vm job','created',$1,$2::jsonb,"
            '\'{"workspace":{"backend":"vm"}}\') RETURNING id',
            lane,
            json.dumps(
                {
                    "vm": {"requested": True},
                    "_workspace_contract": build_workspace_contract(
                        {"workspace": {"backend": "vm"}}
                    ).to_context(),
                }
            ),
        )
    identity = {
        "generation": str(uuid4()),
        "vm_uid": str(uuid4()),
        "pvc_uid": str(uuid4()),
    }
    await upgrade._set_vm(
        db,
        owner,
        status="ready",
        ssh_ready_source="provisioner_probe",
        identity_authenticated=True,
        provision_generation=identity["generation"],
        identity_provision_generation=identity["generation"],
        vm_uid=identity["vm_uid"],
        rootdisk_pvc_uid=identity["pvc_uid"],
        active_pod_uid=str(uuid4()),
        provisioned_at=time.time() - 600,
        ssh_host="10.42.0.91",
        pod_ip="10.42.0.91",
        ssh_port=22,
        ssh_host_key_fingerprint="SHA256:" + "A" * 43,
    )
    if lane == "pinned":
        agent = await db.fetchval(
            "INSERT INTO agents(config_name,hostname,status) "
            "VALUES('worker_base','vm-agent','ready') RETURNING id"
        )
        assert await db.claim_job_for_agent(str(owner), str(agent))
        return owner, identity, {"agent_id": str(agent)}
    admitted, _ = await db.admit_stateless_worker_job(
        str(owner), fair_key=None, priority=0, allow_vm_workspace=True
    )
    assert admitted
    claim = await claim_worker_batch(db, pod_name="worker", affinity_grace_seconds=0)
    assert claim is not None and claim.unit_id == owner
    return owner, identity, {"lease_token": claim.lease_token}


class OldContainers(Containers):
    """What the route asks besides is answered by the real provisioner."""

    def __getattr__(self, name):
        return getattr(container_module.ContainerProvisioner(), name)


class Ending:
    """One Job, everything around it, and the report that ends it."""

    def __init__(self, db, monkeypatch, owner, identity, executor):
        self.db, self.owner, self.executor = db, owner, executor
        self.monkeypatch = monkeypatch
        self.controller = ControllerFake(identity)
        self.manager, self.reconciler, self.store = _start(db, self.controller)
        self.containers = OldContainers(db)
        self.archive = _archive_route(db, self.controller, self.containers)
        self.archived = 0

        async def archive(job_id, **kwargs):
            self.archived += 1
            return await self.archive(job_id, **kwargs)

        _patch_normal_route_dependencies(
            monkeypatch,
            database=db,
            terminal_effects=AsyncMock(return_value={"actions": []}),
            workspace_cleanup=AsyncMock(side_effect=archive),
        )
        monkeypatch.setattr(vm_provisioner_module, "vm_provisioner", self.controller)
        monkeypatch.setattr(container_module, "container_provisioner", self.containers)
        monkeypatch.setattr(
            main.app.state.resources.settings, "completion_commands_enabled", False
        )

    async def report(self, **result):
        """The real ``/complete``, and what a worker does after its answer."""
        answer = await b08_helpers.complete_job_legacy(
            None,
            str(self.owner),
            JobCompleteRequest(
                should_stop=True, **{"goal_achieved": True, **result}, **self.executor
            ),
            _authorized=True,
        )
        if token := self.executor.get("lease_token"):
            async with self.db.acquire() as conn:
                await complete_unit(
                    conn, unit_id=self.owner, lease_token=token, consumed_seq=0
                )
        return answer

    async def end_without_teardown(self):
        """Its report was taken, and nothing of the Job was released."""
        with patch.object(
            completion_effects,
            "run_completion_workspace_teardown",
            AsyncMock(return_value={"actions": []}),
        ):
            await self.report()
        assert await _admissions(self.db, self.owner) == []

    async def teardown(self):
        return await b08_helpers.run_completion_workspace_teardown(
            str(self.owner), None
        )

    async def row(self):
        return await self.db.get_job(str(self.owner))

    def controls(self):
        controls = _controls(self.db, self.controller)
        controls.dependencies.archive_and_cleanup_workspace = self.archive
        controls.dependencies.completion_commands_enabled = lambda: False
        return controls

    async def minute_pass(self):
        """What the orchestrator does every minute, after an update too."""
        await self.controls().reconcile_terminal_vm_cleanups()

    async def later(self):
        """The next try of whoever has this lane, after the pause."""
        if await self.db.fetchval(
            "SELECT execution_lane='pinned' FROM jobs WHERE id=$1", self.owner
        ):
            await _ticks(self.db, self.owner, self.reconciler, 1)
        else:
            await _minutes_pass(self.db, self.owner)
            await self.minute_pass()

    async def delete(self):
        """A person deletes the Job, up to its row.

        The audit of the row wants a durable creation, which these VMs do not
        have, and the record of the old container is its provisioner's.
        """
        row = the_row_may_go(self.db, self.monkeypatch)
        self.monkeypatch.setattr(
            self.db, "job_workspace_delete_blocker", AsyncMock(return_value=None)
        )
        person = await self.db.fetchval(
            "INSERT INTO users(display_name,is_approved) VALUES('person',TRUE) "
            "RETURNING id"
        )
        answer = await self.controls().delete(
            str(self.owner),
            caller={"id": person, "is_admin": True},
            job=await self.row(),
        )
        assert answer["status"] == "deleted"
        row.assert_awaited_once()


async def _ending(db, monkeypatch, tmp_path, shape):
    return Ending(db, monkeypatch, *await _working_job(db, tmp_path, shape))


@pytest.mark.asyncio
@pytest.mark.parametrize("shape", SHAPES)
async def test_an_ended_vm_job_frees_its_vm(db, monkeypatch, tmp_path, shape):
    job = await _ending(db, monkeypatch, tmp_path, shape)
    order = []

    async def while_it_saves():
        order.append(("save", list(job.containers.released)))
        assert await _admissions(db, job.owner) == []

    async def when_it_deletes():
        order.append(("delete", await _admissions(db, job.owner)))

    job.store.during = while_it_saves
    job.controller.before_delete = when_it_deletes

    answer = await job.report()

    assert answer["new_status"] == "completed"
    assert answer["actions"][-1] == "vm released"
    # The old container goes first, saved. Then the VM is saved, and only then
    # does it go, with its disk.
    before = [True] if shape.endswith("upgraded") else []
    assert order == [("save", before), ("delete", [(RELEASE, None)])]
    assert job.containers.released == before
    assert (job.store.saves, job.controller.deletes) == (["strict"], [PURGE])
    assert await _admissions(db, job.owner) == [(RELEASE, "completed")]
    assert (
        await db.fetchval(
            "SELECT pvc_uid::text FROM vm_workspace_cleanup_admissions WHERE owner_id=$1 "
            "AND source=$2",
            job.owner,
            RELEASE,
        )
        == (job.controller.identity["pvc_uid"])
    )
    context = await _context(db, job.owner)
    assert context["vm"]["status"] == "deleted"
    assert context["snapshot"]["source_type"] == "vm"

    again = await job.teardown()

    assert again == {"actions": [], "teardown_disposition": "completed"}
    assert job.containers.released == before
    assert (job.store.saves, job.controller.deletes) == (["strict"], [PURGE])
    assert await _admissions(db, job.owner) == [(RELEASE, "completed")]
    await job.delete()
    assert (job.store.saves, job.controller.deletes) == (["strict"], [PURGE])


@pytest.mark.asyncio
@pytest.mark.parametrize("shape", SHAPES)
async def test_a_failed_save_leaves_the_job_free(db, monkeypatch, tmp_path, shape):
    job = await _ending(db, monkeypatch, tmp_path, shape)
    job.store.works = False

    answer = await job.report()

    assert answer["actions"][-1] == "vm kept, save is due"
    assert job.controller.deletes == [] and job.controller.vm_present
    assert await _admissions(db, job.owner) == []

    job.store.works = True
    await job.later()

    assert (job.store.saves, job.controller.deletes) == (["strict"] * 2, [PURGE])
    assert await _open_admissions(db, job.owner) == []


@pytest.mark.asyncio
@pytest.mark.parametrize("shape", SHAPES)
async def test_a_job_that_ended_undelivered_frees_its_vm(
    db, monkeypatch, tmp_path, shape
):
    """Its pull request was never found: ``cancelled``, and it cannot go on."""
    from orchestrator.services import completion
    from orchestrator.services.deliverable_gate import DeliverableGateResult

    job = await _ending(db, monkeypatch, tmp_path, shape)
    monkeypatch.setattr(
        completion,
        "apply_deliverable_gate",
        AsyncMock(
            return_value=DeliverableGateResult(
                "cancelled", [], False, "blocked_undelivered"
            )
        ),
    )

    answer = await job.report()

    assert answer["new_status"] == "cancelled"
    assert answer["actions"][-1] == "vm released"
    assert (job.store.saves, job.controller.deletes) == (["strict"], [PURGE])
    assert await _admissions(db, job.owner) == [(RELEASE, "completed")]


HELD = {
    "goes_on": "UPDATE jobs SET status='processing' WHERE id=$1",
    "agent": "UPDATE jobs SET assigned_agent_id=$2 WHERE id=$1",
    "child": "UPDATE jobs SET parent_job_id=$2 WHERE id=$1",
    "borrowed": "UPDATE jobs SET parent_job_id=$2,context=context||"
    "'{\"inherits_parent_workspace\":true}' WHERE id=$1",
}
STILL_USED = "the VM of the job is still in use"
CHILD_LATER = (
    "the VM of a child job is freed by the next clean-up pass, in a few minutes"
)


async def _parent(db):
    return await db.fetchval(
        "INSERT INTO jobs(description,status,execution_lane) "
        "VALUES('parent','processing','pinned') RETURNING id"
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("shape", "why"),
    [
        *(("stateless_upgraded", why) for why in HELD),
        # The agent that reported the end of a pinned Job stays on its row.
        *(("pinned_upgraded", why) for why in HELD if why != "agent"),
    ],
)
async def test_what_must_not_be_released(db, monkeypatch, tmp_path, shape, why):
    job = await _ending(db, monkeypatch, tmp_path, shape)
    await job.end_without_teardown()
    other = []
    if why == "agent":
        other = [
            await db.fetchval(
                "INSERT INTO agents(config_name,hostname,status) "
                "VALUES('worker_base','other','ready') RETURNING id"
            )
        ]
    elif why in {"child", "borrowed"}:
        other = [await _parent(db)]
    await _unchecked(db, HELD[why], job.owner, *other)
    before = await _context(db, job.owner)

    result = await job.teardown()

    if why == "borrowed":
        assert result["actions"] == ["inherited workspace retained by root owner"]
    else:
        assert result["teardown_disposition"] == "retry_pending"
        assert result["error"] == (CHILD_LATER if why == "child" else STILL_USED)
    assert (job.store.saves, job.controller.deletes) == ([], [])
    assert job.containers.released == []
    assert await _admissions(db, job.owner) == []
    assert await _context(db, job.owner) == before


@pytest.mark.asyncio
@pytest.mark.parametrize("shape", ["stateless", "pinned"])
async def test_the_vm_of_a_child_goes_with_the_next_pass(
    db, monkeypatch, tmp_path, shape
):
    job = await _ending(db, monkeypatch, tmp_path, shape)
    await job.end_without_teardown()
    await _unchecked(db, HELD["child"], job.owner, await _parent(db))
    assert (await job.teardown())["error"] == CHILD_LATER

    await job.later()

    assert (job.store.saves, job.controller.deletes) == (["strict"], [PURGE])
    assert await _open_admissions(db, job.owner) == []


async def _opens_the_ide(db, job, *, until):
    """Somebody has the IDE of the VM open: its connection holds a lease."""
    await db.merge_ide_session_context(str(job.owner), {"status": "active"})
    identity = job.controller.identity
    await _unchecked(
        db,
        "INSERT INTO vm_idle_access_leases(id,owner_kind,owner_id,"
        "provision_generation,vm_uid,kind,claimed_by,expires_at,max_expires_at) "
        "VALUES(gen_random_uuid(),'job',$1,$2,$3,'ide','tab',"
        "clock_timestamp()+$4::interval,clock_timestamp()+interval '1 hour')",
        job.owner,
        UUID(identity["generation"]),
        UUID(identity["vm_uid"]),
        until,
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("by", ["end", "pass"])
@pytest.mark.parametrize("stuck", [False, True], ids=["fresh", "stuck"])
@pytest.mark.parametrize("shape", ["stateless", "pinned"])
async def test_an_open_ide_keeps_the_vm(db, monkeypatch, tmp_path, shape, stuck, by):
    """The same rule for the end and for the pass: the lease of its connection."""
    job = await _ending(db, monkeypatch, tmp_path, shape)
    await (_stuck(job) if stuck else job.end_without_teardown())
    before = await _admissions(db, job.owner)
    await _opens_the_ide(db, job, until=timedelta(minutes=5))

    async def tries():
        if by == "end":
            return (await job.teardown())["actions"]
        await _minutes_pass(db, job.owner)
        await job.minute_pass()

    assert await tries() in (None, ["vm kept, save is due"])
    assert (job.store.saves, job.controller.deletes) == ([], [])
    assert await _admissions(db, job.owner) == before

    # The browser went away, and nobody closed the IDE.
    await _unchecked(
        db,
        "UPDATE vm_idle_access_leases SET expires_at=clock_timestamp() WHERE owner_id=$1",
        job.owner,
    )
    if by == "pass" and shape == "pinned" and not stuck:
        # The reaper also waits until the IDE is written off.
        await _unchecked(
            db, "UPDATE jobs SET context=context-'ide_session' WHERE id=$1", job.owner
        )
        await _ticks(db, job.owner, job.reconciler, 1)
    else:
        assert await tries() in (None, ["vm released"])
    assert (job.store.saves, job.controller.deletes) == (["strict"], [PURGE])


@pytest.mark.asyncio
async def test_a_closed_ide_holds_nothing(db, monkeypatch, tmp_path):
    """A person looked into the VM while the Job worked."""
    job = await _ending(db, monkeypatch, tmp_path, "pinned")
    await db.merge_ide_session_context(str(job.owner), {"status": "expired"})

    await job.report()

    assert job.controller.deletes == [PURGE]


# --- Jobs that are stuck already ---------------------------------------------


async def _stuck(job, *, container="deleted"):
    """What the version before left: the Job ended, and its broad claim is open.

    It refused the clean-up of the VM. The container was released under it
    (``deleted``), or not yet (``ready``: its release failed).
    """
    await job.end_without_teardown()
    if container == "deleted" and _container_context(await job.row()):
        await job.containers.release_workspace(SimpleNamespace(id=job.owner))
    request, digest = legacy_completion_cleanup_identity(job.owner)
    permit = await VMWorkspaceRecoveryStore(job.db).acquire_cleanup_permit(
        owner_kind="job",
        owner_id=job.owner,
        pvc_uid=None,
        request_id=request,
        intent_digest=digest,
        source=BROAD,
    )
    assert permit.allowed, permit.reason
    assert await _admissions(job.db, job.owner) == [(BROAD, None)]


async def _critic_that_ended(job):
    child = await _critic(job.db, job.owner)
    await _unchecked(job.db, "UPDATE jobs SET status='completed' WHERE id=$1", child)


@pytest.mark.asyncio
@pytest.mark.parametrize("by", ["pass", "person", "end"])
@pytest.mark.parametrize("shape", SHAPES)
async def test_a_row_that_is_stuck_already_is_freed(
    db, monkeypatch, tmp_path, shape, by
):
    job = await _ending(db, monkeypatch, tmp_path, shape)
    await _stuck(job)

    if by == "pass":
        await job.minute_pass()
    elif by == "end":
        assert (await job.teardown())["actions"] == ["vm released"]
    else:
        await prepare_checkpoint_rows(db, job.owner, checkpoint_count=2)
        await job.delete()
        assert await checkpoint_row_counts(db, job.owner) == (0, 0, 0)

    assert job.store.saves == ([] if by == "person" else ["strict"])
    assert job.controller.deletes == [PURGE]
    assert len(job.containers.released) == shape.endswith("upgraded")
    [(source, outcome), release] = await _admissions(db, job.owner)
    assert source == BROAD and outcome.startswith("superseded_before_issue:")
    assert release == (RELEASE, "completed")
    if by != "person":
        await job.delete()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("shape", "with_it"),
    [
        *itertools.product(
            ["stateless_upgraded", "pinned_upgraded"],
            ["container", "critic", "ide", "vm_before"],
        ),
        ("pinned", "undelivered"),
        ("pinned", "parent"),
        ("stateless", "parent"),
    ],
)
async def test_what_a_stuck_job_may_have_had(db, monkeypatch, tmp_path, shape, with_it):
    job = await _ending(db, monkeypatch, tmp_path, shape)
    await _stuck(job, container="ready" if with_it == "container" else "deleted")
    if with_it == "critic":
        await _critic_that_ended(job)
    elif with_it == "ide":
        await db.merge_ide_session_context(str(job.owner), {"status": "expired"})
    elif with_it == "vm_before":
        # Its first VM went while the Job waited. And the agent that ended the
        # Job is removed from the row after a day.
        await _unchecked(
            db,
            "UPDATE jobs SET assigned_agent_id=NULL,context=context||"
            '\'{"last_vm":{"status":"deleted"}}\' WHERE id=$1',
            job.owner,
        )
    elif with_it == "undelivered":
        await _unchecked(db, UNDELIVERED, job.owner)
    elif with_it == "parent":
        # A child with a VM of its own.
        await _unchecked(db, HELD["child"], job.owner, await _parent(db))

    await job.minute_pass()

    assert (job.store.saves, job.controller.deletes) == (["strict"], [PURGE])
    assert job.containers.released == [True] * shape.endswith("upgraded")
    assert await _open_admissions(db, job.owner) == []


@pytest.mark.asyncio
@pytest.mark.parametrize("shape", SHAPES)
async def test_a_stuck_job_whose_save_fails_is_free(db, monkeypatch, tmp_path, shape):
    """The same states as after any other end: no clean-up stays open."""
    job = await _ending(db, monkeypatch, tmp_path, shape)
    await _stuck(job)
    job.store.works = False

    await job.minute_pass()

    assert job.store.saves == ["strict"] and job.controller.deletes == []
    assert await _open_admissions(db, job.owner) == []
    for _ in range(5):
        await job.later()
    assert job.store.saves == ["strict"] * 5
    assert job.controller.deletes == [{"purge_disk": False}]
    assert (await _vm(db, job.owner))["rootdisk"] == "kept"
    assert await _open_admissions(db, job.owner) == []


@pytest.mark.asyncio
async def test_a_stuck_job_waits_for_its_critic(db, monkeypatch, tmp_path):
    job = await _ending(db, monkeypatch, tmp_path, "pinned")
    await _stuck(job)
    critic = await _critic(db, job.owner)

    await job.minute_pass()

    assert (job.store.saves, job.controller.deletes) == ([], [])
    assert job.controller.vm_present

    await _unchecked(db, "UPDATE jobs SET status='completed' WHERE id=$1", critic)
    await _minutes_pass(db, job.owner)
    await job.minute_pass()

    assert (job.store.saves, job.controller.deletes) == (["strict"], [PURGE])
    assert await _open_admissions(db, job.owner) == []


@pytest.mark.asyncio
@pytest.mark.parametrize("shape", ["stateless", "pinned"])
async def test_a_person_deletes_a_stuck_child(db, monkeypatch, tmp_path, shape):
    job = await _ending(db, monkeypatch, tmp_path, shape)
    await _stuck(job)
    await _unchecked(db, HELD["child"], job.owner, await _parent(db))

    await job.delete()

    assert (job.store.saves, job.controller.deletes) == ([], [PURGE])
    assert await _open_admissions(db, job.owner) == []


async def _children(db, parent, workspace='{"workspace_container":{"status":"ready"}}'):
    """One that works and one that waits for a person, on both lanes, each in a
    container of its own."""
    agent = await db.fetchval(
        "INSERT INTO agents(config_name,hostname,status) "
        "VALUES('worker_base','child-agent','working') RETURNING id"
    )
    for status, lane in itertools.product(
        ["processing", "waiting_for_reply"], ["pinned", "stateless"]
    ):
        await _unchecked(
            db,
            "INSERT INTO jobs(description,status,execution_lane,parent_job_id,"
            "assigned_agent_id,context) VALUES('child',$2,$3,$1,$4,$5::jsonb)",
            parent,
            status,
            lane,
            agent if (status, lane) == ("processing", "pinned") else None,
            workspace,
        )
    await db.execute(
        "UPDATE agents SET current_job_id=(SELECT id FROM jobs "
        "WHERE assigned_agent_id=$1) WHERE id=$1",
        agent,
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("left", ["stuck", "cut_off"])
@pytest.mark.parametrize("shape", ["stateless", "pinned"])
async def test_the_children_of_a_job_nobody_cancelled_go_on(
    db, monkeypatch, tmp_path, shape, left
):
    """``cancelled`` is only how an undelivered end is written."""
    job = await _ending(db, monkeypatch, tmp_path, shape)
    if left == "stuck":
        await _stuck(job)
        await _unchecked(db, UNDELIVERED, job.owner)
    else:
        await job.end_without_teardown()
        await _unchecked(db, UNDELIVERED, job.owner)
        job.controller.before_delete = AsyncMock(side_effect=Killed)
        with suppress(Killed):
            await job.teardown()
        job.controller.before_delete = None
        await _minutes_pass(db, job.owner)
    await _children(db, job.owner)
    of_the_children = (
        "SELECT array_agg(j ORDER BY id) FROM jobs j WHERE parent_job_id=$1"
    )
    before = await db.fetchval(of_the_children, job.owner)
    assert len(before) == 4
    assert [row["id"] for row in await db.list_terminal_vm_cleanup_jobs()] == [
        str(job.owner)
    ]

    await job.minute_pass()

    assert await db.fetchval(of_the_children, job.owner) == before
    if shape == "pinned":
        assert job.controller.deletes == [PURGE]
        assert await _open_admissions(db, job.owner) == []


TOUCHED = {
    "goes_on": "UPDATE jobs SET status='processing' WHERE id=$1",
    "retires": "UPDATE jobs SET context=jsonb_set(context,'{vm,status}',"
    "'\"retiring_process_zero\"') WHERE id=$1",
    "suspended": "UPDATE jobs SET context=jsonb_set(context,'{vm,status}',"
    "'\"suspended\"') WHERE id=$1",
    "sent": "INSERT INTO vm_workspace_cleanup_admissions(id,owner_kind,owner_id,source,"
    "request_id,intent_digest,parent_admission_id) SELECT gen_random_uuid(),'job',$1,"
    "'child',gen_random_uuid(),'sha256:'||repeat('f',64),id FROM "
    "vm_workspace_cleanup_admissions WHERE owner_id=$1",
    "stopped": "INSERT INTO managed_repository_process_zero_receipts(owner_kind,"
    "owner_id,scope,provisioner,runtime_incarnation) SELECT 'job',$1,'vm','vm',"
    "context->'vm'->>'provision_generation' FROM jobs WHERE id=$1",
    "slept": "INSERT INTO vm_idle_operations(owner_kind,owner_id,phase,episode_id,"
    "episode_revision,provision_generation,vm_uid,vmi_uid,launcher_uid,pvc_uid,"
    "retained_kind,closed_at) VALUES('job',$1,'ready',gen_random_uuid(),1,"
    "gen_random_uuid(),gen_random_uuid(),gen_random_uuid(),gen_random_uuid(),"
    "gen_random_uuid(),'rootdisk',now())",
    "disk_kept_by_name": "UPDATE jobs SET context=jsonb_set(context,"
    "'{vm,workspace_storage}','{}') WHERE id=$1",
    "resumed": "UPDATE jobs SET context=context||'{\"_vm_creation_pending\":true}' "
    "WHERE id=$1",
}
WHY = {
    "goes_on": "the job is not over",
    "retires": "its VM is not recorded as running",
    "suspended": "its VM is not recorded as running",
    "sent": "a clean-up or a stop was begun under it",
    "stopped": "its VM was stopped",
    "slept": "its VM was stopped, slept",
    "disk_kept_by_name": "its disk belongs to a workspace of its own",
    "resumed": "a resume or a cancel of it is open",
}


@pytest.mark.asyncio
@pytest.mark.parametrize("what", TOUCHED)
async def test_a_claim_that_may_have_led_to_something_stays(
    db, monkeypatch, tmp_path, what
):
    job = await _ending(db, monkeypatch, tmp_path, "pinned")
    await _stuck(job)
    await _unchecked(db, TOUCHED[what], job.owner)

    permit = await acquire_vm_cleanup_permit(
        VMWorkspaceRecoveryStore(db),
        owner_kind="job",
        owner_id=str(job.owner),
        identity=VMTeardownIdentity(
            job.controller.identity["generation"],
            job.controller.identity["vm_uid"],
            job.controller.identity["pvc_uid"],
        ),
        source=RELEASE,
        purge_disk=True,
    )

    assert not permit.allowed
    assert WHY[what] in permit.held_by
    assert await _open_admissions(db, job.owner) == [(BROAD, None)]


@pytest.mark.asyncio
async def test_the_minute_pass_logs_no_error_for_a_disk_that_stays(
    db, monkeypatch, tmp_path, caplog
):
    """The VM is gone, and Kubernetes still deletes its disk. The log names a disk
    that does not go once, where that is found."""
    job = await _ending(db, monkeypatch, tmp_path, "stateless")
    await job.end_without_teardown()
    await _minutes_pass(db, job.owner)
    controls = job.controls()
    archive = AsyncMock(side_effect=VMTeardownUnproven("disk_stays"))
    controls.dependencies.archive_and_cleanup_workspace = archive
    caplog.clear()

    assert await controls.reconcile_terminal_vm_cleanups() == 0

    archive.assert_awaited_once()
    assert not [r for r in caplog.records if str(job.owner) in r.getMessage()]


class Clock:
    now = 1000.0

    def monotonic(self):
        return self.now


@pytest.mark.asyncio
@pytest.mark.parametrize("what", ["slept", "sent", "suspended", "disk_kept_by_name"])
async def test_a_job_that_stays_stuck_is_said_once(
    db, monkeypatch, tmp_path, caplog, what
):
    """It tells what a person can do, and does not stand in front of the others."""
    clock = Clock()
    monkeypatch.setattr(job_mutation_controls, "time", clock)
    job = await _ending(db, monkeypatch, tmp_path, "pinned")
    await _stuck(job)
    await _unchecked(db, TOUCHED[what], job.owner)
    if what == "disk_kept_by_name":
        # The workspace that has it is there.
        job.controller._storage_context = AsyncMock(return_value={})
    controls = job.controls()
    caplog.set_level("INFO")
    pauses = []

    for _ in range(8):
        said = len(caplog.records)
        await controls.reconcile_terminal_vm_cleanups()
        [record] = [
            record
            for record in caplog.records[said:]
            if str(job.owner) in record.getMessage()
        ]
        assert record.levelname == ("INFO" if pauses else "WARNING")
        assert record.exc_info is None
        assert WHY[what] in record.getMessage()
        due = controls._stuck_vm_cleanups[str(job.owner)][1]
        pauses.append((due - clock.now) / 60)
        clock.now = due - 1
        assert await controls.reconcile_terminal_vm_cleanups() == 0
        clock.now = due

    assert pauses == [1, 2, 4, 8, 16, 32, 60, 60]
    assert await db.list_terminal_vm_cleanup_jobs(without=[str(job.owner)]) == []
    assert (job.store.saves, job.controller.deletes) == ([], [])

    # What the message asks for.
    await db.execute(
        "UPDATE vm_workspace_cleanup_admissions SET completed_at=now(),"
        "outcome='completed' WHERE owner_id=$1 AND completed_at IS NULL",
        job.owner,
    )
    if what == "disk_kept_by_name":
        # From here on it is the ordinary release of such a VM.
        assert await _open_admissions(db, job.owner) == []
        return
    await job.later()

    if what == "suspended":
        # It has nothing left to save, and its disk stays until a Delete.
        assert (job.store.saves, job.controller.deletes) == ([], [])
        await job.delete()
        assert (job.store.saves, job.controller.deletes) == ([], [PURGE])
    else:
        assert (job.store.saves, job.controller.deletes) == (["strict"], [PURGE])


@pytest.mark.asyncio
@pytest.mark.parametrize("shape", ["pinned_upgraded", "stateless_upgraded"])
async def test_a_stuck_job_whose_container_fails_too_is_said_once(
    db, monkeypatch, tmp_path, caplog, shape
):
    job = await _ending(db, monkeypatch, tmp_path, shape)
    await _stuck(job, container="ready")
    await _unchecked(db, TOUCHED["sent"], job.owner)
    job.containers.works = False
    controls = job.controls()

    await controls.reconcile_terminal_vm_cleanups()
    await controls.reconcile_terminal_vm_cleanups()

    [record] = [
        record
        for record in caplog.records
        if str(job.owner) in record.getMessage() and record.levelname != "INFO"
    ]
    assert record.levelname == "WARNING" and record.exc_info is None
    assert WHY["sent"] in record.getMessage()
    assert "Kubernetes workspace exact teardown is incomplete" in record.getMessage()


@pytest.mark.asyncio
async def test_a_delete_of_a_job_that_stays_stuck_takes_nothing(
    db, monkeypatch, tmp_path
):
    job = await _ending(db, monkeypatch, tmp_path, "stateless_upgraded")
    await _stuck(job)
    await _unchecked(db, TOUCHED["sent"], job.owner)
    await prepare_checkpoint_rows(db, job.owner, checkpoint_count=2)

    for _ in range(2):
        with pytest.raises(HTTPException) as refused:
            await job.delete()
        assert refused.value.status_code == 503

    assert (job.store.saves, job.controller.deletes) == ([], [])
    assert await checkpoint_row_counts(db, job.owner) == (2, 2, 2)
    assert await _admissions(db, job.owner) == [(BROAD, None)]
    assert (await job.row())["status"] == "completed"


# --- commands on --------------------------------------------------------------


@pytest.mark.asyncio
@pytest.mark.parametrize("shape", SHAPES)
async def test_with_commands_on_nothing_changes(db, monkeypatch, tmp_path, shape):
    """The captured teardown of the command does it, and not the archive route."""
    job = await _ending(db, monkeypatch, tmp_path, shape)
    await job.end_without_teardown()
    routed = Mock(side_effect=AssertionError("only with commands off"))
    monkeypatch.setattr(legacy, "routes_terminal_vm_to_archive", routed)
    release, nominated = job.containers.release_workspace, []

    async def while_the_container_goes(*args, **kwargs):
        # The old container had no volume of its own.
        await _unchecked(
            db,
            "UPDATE vm_workspace_cleanup_admissions SET pvc_uid=NULL WHERE owner_id=$1",
            job.owner,
        )
        nominated.append(await db.list_terminal_vm_cleanup_jobs())
        return await release(*args, **kwargs)

    upgraded = shape.endswith("upgraded")
    if upgraded:
        monkeypatch.setattr(
            job.containers, "release_workspace", while_the_container_goes
        )

    result = await _finalize(
        db,
        job.owner,
        job.controller,
        await _command(db, job.owner),
        job.containers if shape.endswith("upgraded") else None,
    )

    assert result.state == "done", result
    assert result.outcome["actions"] == [
        *["k8s workspace released"] * upgraded,
        "vm released",
    ]
    assert job.archived == 0
    # The pass of every minute leaves the Job to its command.
    assert nominated == [[]] * upgraded
    assert (job.store.saves, job.controller.deletes) == (["strict"], [PURGE])
    # The first one is that of the old container alone.
    assert await _admissions(db, job.owner) == [
        *[(BROAD, "completed")] * upgraded,
        (RELEASE, "completed"),
    ]
