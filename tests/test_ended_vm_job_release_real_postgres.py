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
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch
from uuid import uuid4

import pytest

from orchestrator import main
from orchestrator.schemas.job_runtime import JobCompleteRequest
from orchestrator.services import completion_effects
from orchestrator.services import container_provisioner as container_module
from orchestrator.services import vm_legacy_completion_cleanup as legacy
from orchestrator.services import vm_provisioner as vm_provisioner_module
from orchestrator.services.completion_teardown_replay import (
    legacy_completion_cleanup_identity,
)
from orchestrator.services.vm_provisioner import VMTeardownIdentity
from orchestrator.services.vm_workspace_recovery_store import (
    VMWorkspaceRecoveryStore,
    acquire_vm_cleanup_permit,
)
from shared.run_queue import complete_unit
from shared.worker_queue import claim_worker_batch
from shared.workspace_contract import build_workspace_contract
from tests import b08_completion_helpers as b08_helpers
from tests import test_vm_upgrade_lane_real_postgres as upgrade
from tests.test_job_completion_endpoint_wrapper import (
    _patch_normal_route_dependencies,
)
from tests.test_job_end_saves_first_real_postgres import (
    RELEASE,
    Containers,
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
        row = AsyncMock(return_value=True)
        self.monkeypatch.setattr(self.db, "delete_job", row)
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
    if shape.startswith("stateless"):
        # The rule for the disk of a cancelled Job holds its VM, as before.
        assert "cancel retention remains held" in answer["actions"][-1]
        assert await _admissions(db, job.owner) == []
        return
    assert answer["actions"][-1] == "vm released"
    assert (job.store.saves, job.controller.deletes) == (["strict"], [PURGE])
    assert await _admissions(db, job.owner) == [(RELEASE, "completed")]


HELD = {
    "goes_on": "UPDATE jobs SET status='processing' WHERE id=$1",
    "agent": "UPDATE jobs SET assigned_agent_id=$2 WHERE id=$1",
    "child": "UPDATE jobs SET parent_job_id=$2 WHERE id=$1",
    "borrowed": "UPDATE jobs SET parent_job_id=$2,context=context||"
    "'{\"inherits_parent_workspace\":true}' WHERE id=$1",
    "ide": "UPDATE jobs SET context=context||"
    '\'{"ide_session":{"status":"active","restore_type":"vm"}}\' WHERE id=$1',
}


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
        other = [
            await db.fetchval(
                "INSERT INTO jobs(description,status,execution_lane) "
                "VALUES('parent','processing','pinned') RETURNING id"
            )
        ]
    await _unchecked(db, HELD[why], job.owner, *other)
    before = await _context(db, job.owner)

    result = await job.teardown()

    if why == "borrowed":
        assert result["actions"] == ["inherited workspace retained by root owner"]
    else:
        assert result["teardown_disposition"] == "retry_pending"
    assert (job.store.saves, job.controller.deletes) == ([], [])
    assert job.containers.released == []
    assert await _admissions(db, job.owner) == []
    assert await _context(db, job.owner) == before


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
        await _unchecked(
            db,
            "UPDATE jobs SET status='cancelled',"
            "completion_outcome_kind='blocked_undelivered' WHERE id=$1",
            job.owner,
        )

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


TOUCHED = {
    "goes_on": "UPDATE jobs SET status='processing' WHERE id=$1",
    "retires": "UPDATE jobs SET context=jsonb_set(context,'{vm,status}',"
    "'\"retiring_process_zero\"') WHERE id=$1",
    "sent": "INSERT INTO vm_workspace_cleanup_admissions(id,owner_kind,owner_id,source,"
    "request_id,intent_digest,parent_admission_id) SELECT gen_random_uuid(),'job',$1,"
    "'child',gen_random_uuid(),'sha256:'||repeat('f',64),id FROM "
    "vm_workspace_cleanup_admissions WHERE owner_id=$1",
    "stopped": "INSERT INTO managed_repository_process_zero_receipts(owner_kind,"
    "owner_id,scope,provisioner,runtime_incarnation) SELECT 'job',$1,'vm','vm',"
    "context->'vm'->>'provision_generation' FROM jobs WHERE id=$1",
    "disk_kept_by_name": "UPDATE jobs SET context=jsonb_set(context,"
    "'{vm,workspace_storage}','{}') WHERE id=$1",
    "resumed": "UPDATE jobs SET context=context||'{\"_vm_creation_pending\":true}' "
    "WHERE id=$1",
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
    assert await _open_admissions(db, job.owner) == [(BROAD, None)]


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

    if shape == "pinned_upgraded":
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
    upgraded = shape.endswith("upgraded")
    assert result.outcome["actions"] == [
        *["k8s workspace released"] * upgraded,
        "vm released",
    ]
    assert job.archived == 0
    # The pass of every minute leaves a pinned Job to its command.
    assert nominated == [[]] * (shape == "pinned_upgraded")
    assert (job.store.saves, job.controller.deletes) == (["strict"], [PURGE])
    # The first one is that of the old container alone.
    assert await _admissions(db, job.owner) == [
        *[(BROAD, "completed")] * upgraded,
        (RELEASE, "completed"),
    ]
